
/**
 * LogEntry represents a single entry in the Raft log.
 * 
 * According to Raft protocol, each log entry contains:
 * - term: The term when entry was received by leader
 * - index: The position in the log (1-indexed in Raft paper, 0-indexed here)
 * - command: The operation to perform (set, get, append, del, strln)
 * - key: The key for the KV store operation
 * - value: The value for set/append operations (optional for get/del/strln)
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
 * Represents the message format for client requests.
 * This is what gets passed to broadcastMessage and stored in the log.
 */
export interface LogCommand {
    command: string;
    key: string;
    value?: string;
}

/**
 * Factory function to create a new LogEntry with proper validation.
 * 
 * @param term - The current term of the leader
 * @param index - The index position for this entry
 * @param command - The command type (set, get, append, del, strln)
 * @param key - The key for the operation
 * @param value - Optional value for set/append commands
 * @returns A new LogEntry object
 */
export function createLogEntry(
    term: number,
    index: number,
    command: string,
    key: string,
    value?: string
): LogEntry {
    // Validate command type
    const validCommands = ['set', 'get', 'append', 'del', 'strln', 'ping', 'change-membership'];
    if (!validCommands.includes(command.toLowerCase())) {
        throw new Error(`Invalid command: ${command}. Valid commands are: ${validCommands.join(', ')}`);
    }

    // Validate that set and append have values
    if ((command === 'set' || command === 'append') && value === undefined) {
        throw new Error(`Command '${command}' requires a value`);
    }

    return {
        term,
        index,
        command: command.toLowerCase(),
        key,
        value
    };
}

/**
 * Serialize a LogEntry for network transmission or disk storage.
 * 
 * @param entry - The LogEntry to serialize
 * @returns JSON string representation
 */
export function serializeLogEntry(entry: LogEntry): string {
    return JSON.stringify(entry);
}

/**
 * Deserialize a LogEntry from JSON string.
 * 
 * @param json - The JSON string to deserialize
 * @returns The deserialized LogEntry
 */
export function deserializeLogEntry(json: string): LogEntry {
    const parsed = JSON.parse(json);
    return {
        term: parsed.term,
        index: parsed.index,
        command: parsed.command,
        key: parsed.key,
        value: parsed.value
    };
}

/**
 * Check if two log entries are equal (same term and index).
 * According to Raft Log Matching Property, if two entries in different logs
 * have the same index and term, they store the same command.
 * 
 * @param a - First log entry
 * @param b - Second log entry
 * @returns true if entries have same term and index
 */
export function entriesMatch(a: LogEntry, b: LogEntry): boolean {
    return a.term === b.term && a.index === b.index;
}
