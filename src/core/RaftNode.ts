
import { EventEmitter } from 'events';
import * as fs from 'fs';
import * as path from 'path';
import {
    NodeState,
    NodeAddress,
    NodeConfig,
    VoteRequest,
    VoteResponse,
    LogRequest,
    LogResponse,
    LogEntry,
    LogCommand,
    MembershipChangeRequest,
    MembershipChangeResponse,
    ApplyMembershipRequest,
    ApplyMembershipResponse
} from './types';
import { RaftTimers } from './timers';
import { LogManager } from '../log/LogManager';
import KVStore from '../app/KVStore';
import { Logger } from 'winston';

/**
 * The implementation follows the Raft paper by Ongaro and Ousterhout.
 */

export class RaftNode extends EventEmitter {
    
    public currentTerm: number = 0;
    public votedFor: string | null = null;
    private logManager: LogManager;

    public commitLength: number = 0;
    public lastApplied: number = 0;
    public currentRole: NodeState = NodeState.FOLLOWER;
    public currentLeader: string | null = null;
    public sentLength: Map<string, number> = new Map();
    
    public ackedLength: Map<string, number> = new Map();

    // ============ Vote Tracking ============
    
    private votesReceived: Set<string> = new Set();

    private config: NodeConfig;
    private timers: RaftTimers;
    private logger: Logger;
    private storagePath: string;
    private kvStore: KVStore;
    private membershipChangeInProgress: boolean = false;

   
    constructor(config: NodeConfig, logger: Logger, storagePath: string = './data', persistEnabled: boolean = true) {
        super();
        this.config = config;
        this.logger = logger;
        this.storagePath = path.join(storagePath, config.id);

        // Initialize the log manager for this node
        this.logManager = new LogManager(config.id, storagePath, persistEnabled);

        // Initialize the KV store for this node
        this.kvStore = new KVStore(config.id, storagePath, persistEnabled);

        // Initialize timers with configured intervals
        this.timers = new RaftTimers(
            config.heartbeatInterval,
            config.electionTimeoutMin,
            config.electionTimeoutMax
        );

        // Register timer event handlers
        this.timers.on('heartbeat', () => this.onPeriodicHeartbeat());
        this.timers.on('electionTimeout', () => this.onElectionTimeout());
        
        // Initialize volatile state
        this.initialize();
    }

    private initialize(): void {
        this.currentTerm = 0;
        this.votedFor = null;
        this.commitLength = 0;
        this.lastApplied = 0;
        this.currentRole = NodeState.FOLLOWER;
        this.currentLeader = null;
        this.votesReceived = new Set();
        this.sentLength = new Map();
        this.ackedLength = new Map();
    }

    /**
     * Load persistent state from disk.
     * includes currentTerm, votedFor, and log entries.
     */
    private async loadPersistentState(): Promise<void> {
        await this.logManager.initialize();
        
        if (this.logManager.getPersistEnabled()) {
            const loadedState = await this.loadFromDisk();
            if (loadedState) {
                this.currentTerm = loadedState.currentTerm;
                this.votedFor = loadedState.votedFor;
                this.commitLength = loadedState.commitLength || 0;
                this.lastApplied = loadedState.lastApplied || 0;
                this.logger.info(
                    `[${this.config.id}] Recovered: term=${this.currentTerm}, ` +
                    `votedFor=${this.votedFor}, commitLength=${this.commitLength}`
                );
            }
        }
    }

    private async loadFromDisk(): Promise<{
        currentTerm: number;
        votedFor: string | null;
        commitLength?: number;
        lastApplied?: number;
    } | null> {
        try {
            const filePath = path.join(this.storagePath, 'state.json');
            if (fs.existsSync(filePath)) {
                const data = fs.readFileSync(filePath, 'utf-8');
                return JSON.parse(data);
            }
        } catch (error) {
            this.logger.error(`[${this.config.id}] Failed to load state from disk:`, error);
        }
        return null;
    }

    private async savePersistentState(): Promise<void> {
        await this.saveToDisk({
            currentTerm: this.currentTerm,
            votedFor: this.votedFor,
            commitLength: this.commitLength,
            lastApplied: this.lastApplied
        });
    }

    private async saveToDisk(state: any): Promise<void> {
        try {
            if (!fs.existsSync(this.storagePath)) {
                fs.mkdirSync(this.storagePath, { recursive: true });
            }
            
            const filePath = path.join(this.storagePath, 'state.json');
            fs.writeFileSync(filePath, JSON.stringify(state, null, 2), 'utf-8');
        } catch (error) {
            this.logger.error(`[${this.config.id}] Failed to save state to disk:`, error);
        }
    }

    async start(): Promise<void> {
        await this.loadPersistentState();

        // On recovery, always start as follower
        this.currentRole = NodeState.FOLLOWER;
        this.currentLeader = null;
        this.votesReceived = new Set();
        this.sentLength = new Map();
        this.ackedLength = new Map();

        this.logger.info(`[${this.config.id}] [FOLLOWER] Starting as FOLLOWER, term=${this.currentTerm}`);
        
        // Start election timeout (if no heartbeat received)
        this.timers.resetElectionTimeout();
        
        await this.applyCommittedEntries();
    }

    stop(): void {
        this.timers.stopAll();
        this.logger.info(`[${this.config.id}] Node stopped`);
    }

  
    private onElectionTimeout(): void {
        this.logger.warn(`[${this.config.id}] Election timeout, starting election`);
        
        // Increment term and transition to candidate
        this.currentTerm = this.currentTerm + 1;
        this.currentRole = NodeState.CANDIDATE;
        this.votedFor = this.config.id;
        this.votesReceived = new Set([this.config.id]); // Vote for self
        
        // Save state before sending RPCs
        this.savePersistentState();
        
        // Prepare RequestVote arguments
        const logLength = this.getLogLength();
        let lastTerm = 0;
        if (logLength > 0) {
            lastTerm = this.getLogTerm(logLength - 1);
        }

        const msg: VoteRequest = {
            candidateId: this.config.id,
            term: this.currentTerm,
            logLength: logLength,
            lastTerm: lastTerm
        };

        this.logger.info(`[${this.config.id}] [CANDIDATE] Requesting votes for term ${this.currentTerm}`);

        // Send RequestVote to all peers
        this.config.peers.forEach(node => {
            this.emit('SendVoteRequest', node, msg);
        });

        // Restart election timer (in case this election fails)
        this.timers.resetElectionTimeout();
    }

    public handleVoteRequest(request: VoteRequest): VoteResponse {
        this.logger.info(
            `[${this.config.id}] [FOLLOWER] Received VoteRequest from ${request.candidateId}, term=${request.term}`
        );

        // If candidate's term is higher, update our term and become follower
        if (request.term > this.currentTerm) {
            this.currentTerm = request.term;
            this.currentRole = NodeState.FOLLOWER;
            this.votedFor = null;
            this.savePersistentState();
        }

        // Get our log state for comparison
        const logLength = this.getLogLength();
        let lastTerm = 0;
        if (logLength > 0) {
            lastTerm = this.getLogTerm(logLength - 1);
        }

        // Log comparison: candidate's log must be at least as up-to-date as ours
        // "Up-to-date" defined as: higher last term, OR same term with >= length
        const logOk = (request.lastTerm > lastTerm) || 
                      (request.lastTerm === lastTerm && request.logLength >= logLength);

        // Grant vote if:
        // 1. Candidate's term matches ours
        // 2. Candidate's log is at least as up-to-date
        // 3. We haven't voted for anyone else this term
        if (request.term === this.currentTerm && 
            logOk && 
            (this.votedFor === null || this.votedFor === request.candidateId)) {
            
            this.votedFor = request.candidateId;
            this.savePersistentState();
            this.timers.resetElectionTimeout(); // Reset election timer when granting vote
            
            this.logger.info(`[${this.config.id}] [FOLLOWER] Granted vote to ${request.candidateId}`);
            return {
                voterId: this.config.id,
                term: this.currentTerm,
                granted: true
            };
        } else {
            this.logger.info(`[${this.config.id}] [FOLLOWER] Rejected vote to ${request.candidateId}`);
            return {
                voterId: this.config.id,
                term: this.currentTerm,
                granted: false
            };
        }
    }

    public handleVoteResponse(response: VoteResponse): void {
        if (this.currentRole === NodeState.CANDIDATE && 
            response.term === this.currentTerm && 
            response.granted) {
            
            this.votesReceived.add(response.voterId);
            this.logger.info(
                `[${this.config.id}] Got vote from ${response.voterId}, ` +
                `total=${this.votesReceived.size}`
            );

            // Check if we have majority
            const nodesCount = this.config.peers.length + 1; // +1 for self
            const majority = Math.floor(nodesCount / 2) + 1;
            
            if (this.votesReceived.size >= majority) {
                // We won the election!
                this.becomeLeader();
            }
        } else if (response.term > this.currentTerm) {
            // Discovered higher term, step down
            this.currentTerm = response.term;
            this.currentRole = NodeState.FOLLOWER;
            this.votedFor = null;
            this.timers.stopHeartbeat();
            this.timers.resetElectionTimeout();
            this.savePersistentState();
        }
    }

    private becomeLeader(): void {
        this.currentRole = NodeState.LEADER;
        this.currentLeader = this.config.id;

        this.logger.info(`[${this.config.id}] [LEADER] Won election for term ${this.currentTerm}`);

        // Stop election timer, start heartbeat
        this.timers.stopElectionTimeout();
        this.timers.startHeartbeat();

        const logLength = this.getLogLength();
        this.config.peers.forEach(peer => {
            this.sentLength.set(peer.id, logLength);
            this.ackedLength.set(peer.id, 0);
        });
        // Leader's own acked length is its log length
        this.ackedLength.set(this.config.id, logLength);

        // Send initial empty AppendEntries (heartbeat) to all peers
        this.config.peers.forEach(peer => {
            this.replicateLog(peer.id);
        });
    }

    // ============ HEARTBEAT & LOG REPLICATION ============

    private onPeriodicHeartbeat(): void {
        if (this.currentRole === NodeState.LEADER) {
            this.config.peers.forEach(peer => {
                this.replicateLog(peer.id);
            });
        }
    }

    public broadcastMessage(msg: LogCommand): void {
        if (this.currentRole === NodeState.LEADER) {
            // Append to our log
            this.appendToLog(msg, this.currentTerm);
            
            const logLength = this.getLogLength();
            this.ackedLength.set(this.config.id, logLength);

            // Replicate to all followers
            this.config.peers.forEach(peer => {
                this.replicateLog(peer.id);
            });
        } else {
            // Not leader, forward to leader
            this.logger.warn(`[${this.config.id}] Not leader, forward to ${this.currentLeader}`);
            this.emit('forwardToLeader', this.currentLeader, msg);
        }
    }

 
    public replicateLog(followerId: string): void {
        // Get the next index for this follower
        const prefixLen = this.sentLength.get(followerId) ?? 0;
        
        // Get entries to send: all entries from prefixLen onwards
        const suffix = this.getLogSlice(prefixLen);
        
        // Get term of entry just before the new entries (for consistency check)
        let prefixTerm = 0;
        if (prefixLen > 0) {
            prefixTerm = this.getLogTerm(prefixLen - 1);
        }

        // Prepare AppendEntries request
        const msg: LogRequest = {
            leaderId: this.config.id,
            term: this.currentTerm,
            prefixLen: prefixLen,
            prefixTerm: prefixTerm,
            commitLength: this.commitLength,
            suffix: suffix
        };

        this.logger.info(
            `[${this.config.id}] [LEADER] ${suffix.length === 0 ? 'Heartbeat' : 'Log replication'} to ${followerId}, ` +
            `term=${this.currentTerm}, leader=${this.config.id}`
        );

        // Find peer and emit the RPC event
        const peer = this.config.peers.find(p => p.id === followerId);
        if (peer) {
            this.emit('SendLogRequest', peer, msg);
        }
    }

    public handleAppendEntries(request: LogRequest): LogResponse {
        const role = this.currentRole === NodeState.LEADER ? 'LEADER' : 
                     this.currentRole === NodeState.CANDIDATE ? 'CANDIDATE' : 'FOLLOWER';
        
        // Commented out generic log to avoid duplication with specific heartbeat/log replication logs
        // this.logger.info(
        //     `[${this.config.id}] [${role}] Received AppendEntries from ${request.leaderId}, ` +
        //     `term=${request.term}, entries=${request.suffix.length}`
        // );

        // Rule 1: Reply false if term < currentTerm
        if (request.term > this.currentTerm) {
            this.currentTerm = request.term;
            this.votedFor = null;
            this.currentRole = NodeState.FOLLOWER;
            this.timers.stopHeartbeat();
            this.savePersistentState();
        }

        if (request.term < this.currentTerm) {
            this.logger.info(`[${this.config.id}] [FOLLOWER] Rejected AppendEntries (stale term)`);
            return {
                followerId: this.config.id,
                term: this.currentTerm,
                ack: 0,
                success: false
            };
        }

        // Valid leader for this term - update leader and reset election timeout
        if (request.term === this.currentTerm) {
            if (this.currentRole !== NodeState.FOLLOWER) {
                this.currentRole = NodeState.FOLLOWER;
            }
            this.currentLeader = request.leaderId;
            this.timers.resetElectionTimeout();
            if (request.suffix.length === 0) {
                this.logger.info(`[${this.config.id}] [FOLLOWER] Heartbeat received from leader ${request.leaderId}`);
            } else {
                this.logger.info(`[${this.config.id}] [FOLLOWER] Log replication received from leader ${request.leaderId} with ${request.suffix.length} entries`);
            }
        }

        // Rule 2: Check log consistency at prevLogIndex
        const logLength = this.getLogLength();
        const logOk = (logLength >= request.prefixLen) && 
                      (request.prefixLen === 0 || 
                       this.getLogTerm(request.prefixLen - 1) === request.prefixTerm);

        if (!logOk) {
            // Log inconsistency detected - leader will retry with lower nextIndex
            this.logger.info(
                `[${this.config.id}] [FOLLOWER] Log replication failed - inconsistency detected: ` +
                `have ${logLength} entries, leader expects ${request.prefixLen} with term ${request.prefixTerm}`
            );
            return {
                followerId: this.config.id,
                term: this.currentTerm,
                ack: 0,
                success: false
            };
        }

        // Rules 3 & 4: Delete conflicting entries and append new ones
        this.appendEntriesFromLeader(request.prefixLen, request.commitLength, request.suffix);

        // Calculate ack
        const ack = request.prefixLen + request.suffix.length;
        
        if (request.suffix.length === 0) {
            // Heartbeat acknowledged - no additional log needed since "received" log already confirms it
        } else {
            this.logger.info(`[${this.config.id}] [FOLLOWER] Log replication successful, ack=${ack}`);
        }

        return {
            followerId: this.config.id,
            term: this.currentTerm,
            ack: ack,
            success: true
        };
    }

    private appendEntriesFromLeader(
        prefixLen: number, 
        leaderCommit: number, 
        suffix: any[]
    ): void {
        if (suffix.length > 0) {
            const logLength = this.getLogLength();
            
            // Check for conflicts and resolve
            // If we have entries beyond prefixLen, check if they match
            if (logLength > prefixLen) {
                let conflictIndex = -1;
                for (let i = 0; i < suffix.length && (prefixLen + i) < logLength; i++) {
                    if (this.getLogTerm(prefixLen + i) !== suffix[i].term) {
                        conflictIndex = prefixLen + i;
                        break;
                    }
                }
                
                if (conflictIndex !== -1) {
                    this.truncateLog(conflictIndex);
                    this.logger.info(
                        `[${this.config.id}] Truncated log at index ${conflictIndex}`
                    );
                }
            }

            // Append new entries that we don't already have
            const currentLogLength = this.getLogLength();
            for (let i = 0; i < suffix.length; i++) {
                const entryIndex = prefixLen + i;
                if (entryIndex >= currentLogLength) {
                    // This is a new entry, append it
                    const entry = suffix[i];
                    const command: LogCommand = entry.msg || {
                        command: entry.command,
                        key: entry.key,
                        value: entry.value
                    };
                    this.appendToLog(command, entry.term);
                }
            }
        }

        // Rule 5: Update commit index
        if (leaderCommit > this.commitLength) {
            const newCommitLength = Math.min(leaderCommit, this.getLogLength());
            
            for (let i = this.commitLength; i < newCommitLength; i++) {
                const entry = this.getLogEntry(i);
                if (entry) {
                    this.applyEntry(entry);
                }
            }
            
            this.commitLength = newCommitLength;
            this.lastApplied = newCommitLength;
            this.savePersistentState();
            
            this.logger.info(`[${this.config.id}] Updated commitLength to ${this.commitLength}`);
        }
    }

    public handleLogResponse(response: LogResponse): void {
        if (response.term === this.currentTerm && this.currentRole === NodeState.LEADER) {
            if (response.success && response.ack >= (this.ackedLength.get(response.followerId) ?? 0)) {
                this.sentLength.set(response.followerId, response.ack);
                this.ackedLength.set(response.followerId, response.ack);
                
                // Try to commit entries
                this.commitLogEntries();
            } else if ((this.sentLength.get(response.followerId) ?? 0) > 0) {
                // Failed due to log inconsistency - decrement nextIndex and retry
                const newSentLength = (this.sentLength.get(response.followerId) ?? 1) - 1;
                this.sentLength.set(response.followerId, newSentLength);
                
                this.logger.info(
                    `[${this.config.id}] AppendEntries failed for ${response.followerId}, ` +
                    `retrying with nextIndex=${newSentLength}`
                );
                
                // Retry with the updated (lower) nextIndex
                this.replicateLog(response.followerId);
            }
        } else if (response.term > this.currentTerm) {
            // Discovered higher term - step down
            this.currentTerm = response.term;
            this.currentRole = NodeState.FOLLOWER;
            this.votedFor = null;
            this.timers.stopHeartbeat();
            this.timers.resetElectionTimeout();
            this.savePersistentState();
        }
    }

    // ============ COMMIT & APPLY LOGIC ============

    /**
     * Check if any log entries can be committed.
     */
    private commitLogEntries(): void {
        // Minimum acknowledgements needed for majority
        const nodesCount = this.config.peers.length + 1;
        const minAcks = Math.floor(nodesCount / 2) + 1;

        // Collect all match indices (including leader's own)
        const acks: number[] = [this.getLogLength()]; // Leader has all entries
        this.config.peers.forEach(peer => {
            acks.push(this.ackedLength.get(peer.id) ?? 0);
        });
        
        acks.sort((a, b) => b - a);

        const maxReady = acks[minAcks - 1];

        if (maxReady > this.commitLength && 
            maxReady > 0 && 
            this.getLogTerm(maxReady - 1) === this.currentTerm) {
            
            // Apply newly committed entries to state machine
            for (let i = this.commitLength; i < maxReady; i++) {
                const entry = this.getLogEntry(i);
                if (entry) {
                    this.applyEntry(entry);
                }
            }
            
            this.commitLength = maxReady;
            this.lastApplied = maxReady;
            this.savePersistentState();
            
            this.logger.info(`[${this.config.id}] Committed entries up to ${this.commitLength}`);
        }
    }

    private applyEntry(entry: LogEntry): any {
        this.logger.info(
            `[${this.config.id}] Applying entry: index=${entry.index}, ` +
            `command=${entry.command}(${entry.key}${entry.value ? ',' + entry.value : ''})`
        );

        let result: any;

        switch (entry.command.toLowerCase()) {
            case 'set':
                this.kvStore.set(entry.key, entry.value ?? '');
                result = { success: true };
                break;
                
            case 'get':
                result = { success: true, value: this.kvStore.get(entry.key) };
                break;
                
            case 'append':
                this.kvStore.append(entry.key, entry.value ?? '');
                result = { success: true };
                break;
                
            case 'del':
                const deleted = this.kvStore.del(entry.key);
                result = { success: true, value: deleted };
                break;
                
            case 'strln':
                const length = this.kvStore.strln(entry.key);
                result = { success: true, value: length };
                break;
                
            case 'ping':
                result = { success: true, value: this.kvStore.ping() };
                break;
                
            case 'change-membership':
                const newPeers = JSON.parse(entry.value || '[]');
                this.setPeers(newPeers);
                result = { success: true };
                break;
                
            default:
                this.logger.warn(`[${this.config.id}] Unknown command: ${entry.command}`);
                result = { success: false, error: `Unknown command: ${entry.command}` };
        }

        this.emit('applyCommand', entry, result);
        
        return result;
    }

    private async applyCommittedEntries(): Promise<void> {
        while (this.lastApplied < this.commitLength) {
            const entry = this.getLogEntry(this.lastApplied);
            if (entry) {
                this.applyEntry(entry);
            }
            this.lastApplied++;
        }
        this.savePersistentState();
    }

    private appendToLog(msg: LogCommand, term: number): void {
        this.logManager.appendEntry(msg, term);
    }

    private getLogLength(): number {
        return this.logManager.getLength();
    }

    private getLogTerm(index: number): number {
        return this.logManager.getTerm(index);
    }

   
    private getLogSlice(startIndex: number): any[] {
        const entries = this.logManager.getSlice(startIndex);
        // Convert to RPC format: {msg: {...}, term: N}
        return LogManager.toRPCFormat(entries);
    }

    private getLogEntry(index: number): LogEntry | undefined {
        return this.logManager.getEntry(index);
    }

    private truncateLog(fromIndex: number): void {
        this.logManager.truncateFrom(fromIndex);
    }

    public async handleApplyMembership(request: ApplyMembershipRequest): Promise<ApplyMembershipResponse> {
        this.logger.info(
            `[${this.config.id}] Received membership application from ${request.nodeId}`
        );

        // Only leader can accept new members
        if (!this.isLeader()) {
            return {
                success: false,
                error: 'Not leader',
                leaderId: this.currentLeader || undefined
            };
        }

        // Check if membership change is already in progress
        if (this.membershipChangeInProgress) {
            return {
                success: false,
                error: 'Membership change already in progress'
            };
        }

        // Check if node already exists
        const existingNode = this.config.peers.find(p => p.id === request.nodeId);
        if (existingNode) {
            return {
                success: false,
                error: 'Node already exists in cluster'
            };
        }

        // Mark membership change as in progress
        this.membershipChangeInProgress = true;

        try {
            // Add new node to peers list
            const newNode: NodeAddress = {
                id: request.nodeId,
                host: request.nodeAddress.host,
                port: request.nodeAddress.port
            };
            
            this.config.peers.push(newNode);

            // Initialize leader state for new node
            this.sentLength.set(newNode.id, 0); // Start from beginning
            this.ackedLength.set(newNode.id, 0);

            this.logger.info(
                `[${this.config.id}] Added ${newNode.id} to cluster. ` +
                `Starting log synchronization...`
            );

            // Immediately start replicating log to new node
            this.replicateLog(newNode.id);

            // Return current state to new node
            return {
                success: true,
                log: this.getAllLogEntries(),
                clusterMembers: [
                    { id: this.config.id, host: this.config.host, port: this.config.port },
                    ...this.config.peers
                ],
                leaderId: this.config.id
            };
        } finally {
            // Allow other membership changes after a delay
            setTimeout(() => {
                this.membershipChangeInProgress = false;
            }, 1000);
        }
    }

    public async addMember(nodeId: string, nodeAddress: NodeAddress): Promise<MembershipChangeResponse> {
        this.logger.info(`[${this.config.id}] Request to add member: ${nodeId}`);

        // Only leader can modify membership
        if (!this.isLeader()) {
            return {
                success: false,
                error: 'Not leader. Contact leader to add members.'
            };
        }

        // Check if membership change is already in progress
        if (this.membershipChangeInProgress) {
            return {
                success: false,
                error: 'Membership change already in progress. Try again later.'
            };
        }

        // Check if node already exists
        const existingNode = this.config.peers.find(p => p.id === nodeId);
        if (existingNode || nodeId === this.config.id) {
            return {
                success: false,
                error: 'Node already exists in cluster'
            };
        }

        this.membershipChangeInProgress = true;

        try {
            // Add new node to peers list
            const newNode: NodeAddress = {
                id: nodeId,
                host: nodeAddress.host,
                port: nodeAddress.port
            };
            
            this.config.peers.push(newNode);

            // Initialize leader state for new node
            this.sentLength.set(newNode.id, 0); // Start from beginning
            this.ackedLength.set(newNode.id, 0);

            this.logger.info(
                `[${this.config.id}] Added ${newNode.id} to cluster. ` +
                `New cluster size: ${this.config.peers.length + 1}`
            );

            // Emit event so RPC layer knows about new peer
            this.emit('memberAdded', newNode);

            // Start replicating to new member
            this.replicateLog(newNode.id);

            // Log the membership change
            const newPeers = this.getClusterMembers();
            this.broadcastMessage({
                command: 'change-membership',
                key: '',
                value: JSON.stringify(newPeers)
            });

            return {
                success: true,
                currentMembers: [
                    { id: this.config.id, host: this.config.host, port: this.config.port },
                    ...this.config.peers
                ]
            };
        } catch (error: any) {
            // Rollback on error
            this.config.peers = this.config.peers.filter(p => p.id !== nodeId);
            this.sentLength.delete(nodeId);
            this.ackedLength.delete(nodeId);

            return {
                success: false,
                error: error.message || 'Failed to add member'
            };
        } finally {
            setTimeout(() => {
                this.membershipChangeInProgress = false;
            }, 1000);
        }
    }

    public async removeMember(nodeId: string): Promise<MembershipChangeResponse> {
        this.logger.info(`[${this.config.id}] Request to remove member: ${nodeId}`);

        // Only leader can modify membership
        if (!this.isLeader()) {
            return {
                success: false,
                error: 'Not leader. Contact leader to remove members.'
            };
        }

        // Cannot remove self
        if (nodeId === this.config.id) {
            return {
                success: false,
                error: 'Cannot remove leader node. Transfer leadership first.'
            };
        }

        // Check if node exists
        const nodeToRemove = this.config.peers.find(p => p.id === nodeId);
        if (!nodeToRemove) {
            return {
                success: false,
                error: 'Node not found in cluster'
            };
        }

        // Check if membership change is already in progress
        if (this.membershipChangeInProgress) {
            return {
                success: false,
                error: 'Membership change already in progress. Try again later.'
            };
        }

        this.membershipChangeInProgress = true;

        try {
            // Remove node from peers list
            this.config.peers = this.config.peers.filter(p => p.id !== nodeId);

            // Clean up leader state
            this.sentLength.delete(nodeId);
            this.ackedLength.delete(nodeId);

            this.logger.info(
                `[${this.config.id}] Removed ${nodeId} from cluster. ` +
                `New cluster size: ${this.config.peers.length + 1}`
            );

            // Emit event so RPC layer knows peer was removed
            this.emit('memberRemoved', nodeToRemove);

            // Recompute commitIndex with new majority
            this.commitLogEntries();

            // Log the membership change
            const newPeers = this.getClusterMembers();
            this.broadcastMessage({
                command: 'change-membership',
                key: '',
                value: JSON.stringify(newPeers)
            });

            return {
                success: true,
                currentMembers: [
                    { id: this.config.id, host: this.config.host, port: this.config.port },
                    ...this.config.peers
                ]
            };
        } catch (error: any) {
            // Rollback on error
            this.config.peers.push(nodeToRemove);

            return {
                success: false,
                error: error.message || 'Failed to remove member'
            };
        } finally {
            setTimeout(() => {
                this.membershipChangeInProgress = false;
            }, 500);
        }
    }

    public async joinCluster(contactAddress: NodeAddress): Promise<boolean> {
        this.logger.info(
            `[${this.config.id}] Attempting to join cluster via ${contactAddress.id}`
        );

        const request: ApplyMembershipRequest = {
            nodeId: this.config.id,
            nodeAddress: {
                id: this.config.id,
                host: this.config.host,
                port: this.config.port
            }
        };

        // Emit event for RPC layer to handle
        return new Promise((resolve) => {
            this.emit('applyMembership', contactAddress, request, (response: ApplyMembershipResponse) => {
                if (response.success) {
                    // Update our state with cluster info
                    if (response.log) {
                        // Sync log from leader
                        response.log.forEach((entry: LogEntry) => {
                            this.logManager.appendEntry(
                                {
                                    command: entry.command,
                                    key: entry.key,
                                    value: entry.value
                                },
                                entry.term
                            );
                        });
                    }

                    if (response.clusterMembers) {
                        // Update peers list (exclude self)
                        this.config.peers = response.clusterMembers.filter(
                            (node: NodeAddress) => node.id !== this.config.id
                        );
                    }

                    if (response.leaderId) {
                        this.currentLeader = response.leaderId;
                    }

                    this.logger.info(
                        `[${this.config.id}] Successfully joined cluster. ` +
                        `Peers: ${this.config.peers.length}, Leader: ${this.currentLeader}`
                    );

                    resolve(true);
                } else {
                    // If not leader, try the actual leader
                    if (response.leaderId && response.leaderId !== contactAddress.id) {
                        const leaderNode = this.config.peers.find(p => p.id === response.leaderId);
                        if (leaderNode) {
                            this.logger.info(
                                `[${this.config.id}] Redirected to leader ${response.leaderId}, retrying...`
                            );
                            // Retry with leader
                            this.joinCluster(leaderNode).then(resolve);
                            return;
                        }
                    }

                    this.logger.error(
                        `[${this.config.id}] Failed to join cluster: ${response.error}`
                    );
                    resolve(false);
                }
            });
        });
    }

    public getClusterMembers(): NodeAddress[] {
        return [
            { id: this.config.id, host: this.config.host, port: this.config.port },
            ...this.config.peers
        ];
    }

    public setPeers(peers: NodeAddress[]): void {
        this.config.peers = peers.filter(p => p.id !== this.config.id);
    }

    public isMembershipChangeInProgress(): boolean {
        return this.membershipChangeInProgress;
    }

    public getState(): NodeState {
        return this.currentRole;
    }

    public getLeaderId(): string | null {
        return this.currentLeader;
    }

    public isLeader(): boolean {
        return this.currentRole === NodeState.LEADER;
    }

    public getCurrentTerm(): number {
        return this.currentTerm;
    }

    public getCommitLength(): number {
        return this.commitLength;
    }

    public getLogLengthPublic(): number {
        return this.getLogLength();
    }

    public getLastApplied(): number {
        return this.lastApplied;
    }

    public getConfig(): NodeConfig {
        return this.config;
    }

    public getAllLogEntries(): LogEntry[] {
        return this.logManager.getAllEntries();
    }

    public getKVStore(): KVStore {
        return this.kvStore;
    }
}