
import * as fs from 'fs';
import * as path from 'path';
import { LogEntry, LogCommand, createLogEntry, serializeLogEntry, deserializeLogEntry } from './LogEntry';

/**
 * LogManager handles Raft log operations with persistence.
 * Ensures Raft Log Matching Property compliance.
 */
export class LogManager {
    private log: LogEntry[] = [];
    private nodeId: string;
    private storagePath: string;
    private persistEnabled: boolean;

    constructor(nodeId: string, storagePath: string = './data', persistEnabled: boolean = true) {
        this.nodeId = nodeId;
        this.storagePath = path.join(storagePath, nodeId);
        this.persistEnabled = persistEnabled;
        
        // Ensure storage directory exists
        if (this.persistEnabled) {
            this.ensureStorageDirectory();
        }
    }

    async initialize(): Promise<void> {
        if (this.persistEnabled) {
            await this.loadFromDisk();
        }
    }

    appendEntry(command: LogCommand, term: number): LogEntry {
        const index = this.log.length;
        const entry = createLogEntry(
            term,
            index,
            command.command,
            command.key,
            command.value
        );
        
        this.log.push(entry);
        
        // Persist to disk
        if (this.persistEnabled) {
            this.persistEntry(entry);
        }
        
        return entry;
    }

    /**
     * Append entries from leader with conflict resolution.
     * Implements Raft log consistency checks.
     */
    appendEntries(prefixLen: number, suffix: LogEntry[]): boolean {
        if (suffix.length === 0) {
            return true;
        }

        // Check for conflicts and truncate if necessary
        for (let i = 0; i < suffix.length; i++) {
            const logIndex = prefixLen + i;
            
            if (logIndex < this.log.length) {
                if (this.log[logIndex].term !== suffix[i].term) {
                    this.truncateFrom(logIndex);
                    break;
                }
            }
        }

        // Append any entries not yet in our log
        for (let i = 0; i < suffix.length; i++) {
            const logIndex = prefixLen + i;
            
            if (logIndex >= this.log.length) {
                const entry: LogEntry = {
                    term: suffix[i].term,
                    index: logIndex,
                    command: suffix[i].command,
                    key: suffix[i].key,
                    value: suffix[i].value
                };
                this.log.push(entry);
                
                if (this.persistEnabled) {
                    this.persistEntry(entry);
                }
            }
        }

        return true;
    }

   
    getEntry(index: number): LogEntry | undefined {
        if (index < 0 || index >= this.log.length) {
            return undefined;
        }
        return this.log[index];
    }

    getSlice(startIndex: number): LogEntry[] {
        if (startIndex < 0) {
            startIndex = 0;
        }
        if (startIndex >= this.log.length) {
            return [];
        }
        return this.log.slice(startIndex);
    }


    getRange(startIndex: number, endIndex: number): LogEntry[] {
        if (startIndex < 0) startIndex = 0;
        if (endIndex > this.log.length) endIndex = this.log.length;
        if (startIndex >= endIndex) return [];
        
        return this.log.slice(startIndex, endIndex);
    }

    getTerm(index: number): number {
        const entry = this.getEntry(index);
        return entry ? entry.term : 0;
    }

    getLength(): number {
        return this.log.length;
    }

    getPersistEnabled(): boolean {
        return this.persistEnabled;
    }

    getLastIndex(): number {
        return this.log.length - 1;
    }

    getLastTerm(): number {
        if (this.log.length === 0) {
            return 0;
        }
        return this.log[this.log.length - 1].term;
    }

    /**
     * Check if log matches leader's at given prefix (Raft consistency check).
     */
    matchesPrefix(prefixLen: number, prefixTerm: number): boolean {

        if (prefixLen === 0) {
            return true;
        }
        
        // need at least prefixLen entries
        if (this.log.length < prefixLen) {
            return false;
        }
        
        // Check if term at prefixLen-1 matches
        return this.log[prefixLen - 1].term === prefixTerm;
    }

  
    detectConflict(startIndex: number, entries: LogEntry[]): number {
        for (let i = 0; i < entries.length; i++) {
            const logIndex = startIndex + i;
            
            if (logIndex < this.log.length) {
                if (this.log[logIndex].term !== entries[i].term) {
                    return logIndex;
                }
            }
        }
        return -1;
    }

    truncateFrom(fromIndex: number): void {
        if (fromIndex < 0 || fromIndex >= this.log.length) {
            return;
        }
        
        const removedCount = this.log.length - fromIndex;
        this.log.splice(fromIndex);
        
        if (this.persistEnabled) {
            this.persistTruncation(fromIndex);
        }
        
        console.log(`[LogManager-${this.nodeId}] Truncated ${removedCount} entries from index ${fromIndex}`);
    }

    deleteConflictingEntries(fromIndex: number): void {
        this.truncateFrom(fromIndex);
    }

    private ensureStorageDirectory(): void {
        try {
            if (!fs.existsSync(this.storagePath)) {
                fs.mkdirSync(this.storagePath, { recursive: true });
            }
        } catch (error) {
            console.error(`[LogManager-${this.nodeId}] Failed to create storage directory:`, error);
        }
    }

    private getLogFilePath(): string {
        return path.join(this.storagePath, 'log.json');
    }

    private persistEntry(entry: LogEntry): void {
        try {
            this.saveToDisk();
        } catch (error) {
            console.error(`[LogManager-${this.nodeId}] Failed to persist entry:`, error);
        }
    }

    private persistTruncation(fromIndex: number): void {
        try {
            this.saveToDisk();
        } catch (error) {
            console.error(`[LogManager-${this.nodeId}] Failed to persist truncation:`, error);
        }
    }


    private saveToDisk(): void {
        try {
            const filePath = this.getLogFilePath();
            const data = JSON.stringify(this.log, null, 2);
            fs.writeFileSync(filePath, data, 'utf-8');
        } catch (error) {
            console.error(`[LogManager-${this.nodeId}] Failed to save log to disk:`, error);
        }
    }

    /**
     * Load the log from disk.
     */
    private async loadFromDisk(): Promise<void> {
        try {
            const filePath = this.getLogFilePath();
            
            if (fs.existsSync(filePath)) {
                const data = fs.readFileSync(filePath, 'utf-8');
                const entries = JSON.parse(data);
                
                // Validate and load entries
                this.log = entries.map((entry: any, index: number) => ({
                    term: entry.term,
                    index: entry.index ?? index,
                    command: entry.command,
                    key: entry.key,
                    value: entry.value
                }));
                
                console.log(`[LogManager-${this.nodeId}] Loaded ${this.log.length} entries from disk`);
            }
        } catch (error) {
            console.error(`[LogManager-${this.nodeId}] Failed to load log from disk:`, error);
            this.log = [];
        }
    }

    clear(): void {
        this.log = [];
        if (this.persistEnabled) {
            this.saveToDisk();
        }
    }

    getAllEntries(): LogEntry[] {
        return [...this.log];
    }

    /**
     * Check if the log is empty.
     * 
     * @returns true if log has no entries
     */
    isEmpty(): boolean {
        return this.log.length === 0;
    }

    /**
     * Get a string representation of the log for debugging.
     */
    toString(): string {
        return this.log.map(e => 
            `[${e.index}] term=${e.term} ${e.command}(${e.key}${e.value ? ',' + e.value : ''})`
        ).join('\n');
    }

    /**

     * The RPC format uses {msg, term} structure.
     */
    static toRPCFormat(entries: LogEntry[]): any[] {
        return entries.map(entry => ({
            msg: {
                command: entry.command,
                key: entry.key,
                value: entry.value
            },
            term: entry.term
        }));
    }

    static fromRPCFormat(rpcEntries: any[], startIndex: number): LogEntry[] {
        return rpcEntries.map((entry, i) => ({
            term: entry.term,
            index: startIndex + i,
            command: entry.msg?.command ?? entry.command,
            key: entry.msg?.key ?? entry.key,
            value: entry.msg?.value ?? entry.value
        }));
    }
}

export default LogManager;
