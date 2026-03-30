export enum NodeState {
    FOLLOWER = 'FOLLOWER',
    CANDIDATE = 'CANDIDATE',
    LEADER = 'LEADER'
}

export interface NodeAddress {
    id: string;
    host: string;
    port: number;
}

export interface NodeConfig {
    id: string;
    host: string;
    port: number;
    peers: NodeAddress[];
    heartbeatInterval: number;
    electionTimeoutMin: number;
    electionTimeoutMax: number;
}

/**
 * LogEntry represents a single entry in the Raft log.
 * Each entry contains the command to apply to the state machine
 * along with metadata about when it was created.
 */
export interface LogEntry {
    /** The term when this entry was received by the leader */
    term: number;
    /** The position of this entry in the log (0-indexed) */
    index: number;
    /** The command/operation type: 'set' | 'get' | 'append' | 'del' | 'strln' */
    command: string;
    /** The key for the KV store operation */
    key: string;
    /** The value for set/append operations. Optional for get/del/strln */
    value?: string;
}

/**
 * LogCommand represents a client command before it's turned into a LogEntry.
 */
export interface LogCommand {
    command: string;
    key: string;
    value?: string;
}

export interface VoteRequest {
    candidateId: string;
    term: number;
    logLength: number;
    lastTerm: number;
}

export interface VoteResponse {
    voterId: string;
    term: number;
    granted: boolean;
}

export interface LogRequest {
    leaderId: string;
    term: number;
    prefixLen: number;
    prefixTerm: number;
    commitLength: number;
    suffix: any[];
}

export interface LogResponse {
    followerId: string;
    term: number;
    ack: number;
    success: boolean;
}

// Aliases for compatibility with RaftNode.ts
export type RequestVoteRequest = VoteRequest;
export type RequestVoteResponse = VoteResponse;
export type AppendEntriesRequest = LogRequest;
export type AppendEntriesResponse = LogResponse;
export type RaftNodeConfig = NodeConfig;

//membership change related

export interface MembershipChangeRequest {
    type: 'add' | 'remove';
    nodeId: string;
    nodeAddress?: NodeAddress; // Required for 'add'
}

export interface MembershipChangeResponse {
    success: boolean;
    error?: string;
    currentMembers?: NodeAddress[];
}

export interface ApplyMembershipRequest {
    nodeId: string;
    nodeAddress: NodeAddress;
}

export interface ApplyMembershipResponse {
    success: boolean;
    error?: string;
    log?: LogEntry[];
    clusterMembers?: NodeAddress[];
    leaderId?: string;
}