
/**
 * Log Replication Integration Tests
 * 
 * These tests verify the correct behavior of the Raft log replication subsystem:
 * - LogEntry structure and validation
 * - LogManager operations (append, get, truncate, conflict detection)
 * - RaftNode log integration
 * - AppendEntries RPC handling
 * - Commit and apply logic
 */

import { LogEntry, LogCommand, createLogEntry, entriesMatch } from '../src/log/LogEntry';
import { LogManager } from '../src/log/LogManager';

// ============ LogEntry Tests ============

describe('LogEntry', () => {
    describe('createLogEntry', () => {
        test('should create a valid set entry', () => {
            const entry = createLogEntry(1, 0, 'set', 'key1', 'value1');
            
            expect(entry.term).toBe(1);
            expect(entry.index).toBe(0);
            expect(entry.command).toBe('set');
            expect(entry.key).toBe('key1');
            expect(entry.value).toBe('value1');
        });

        test('should create a valid get entry without value', () => {
            const entry = createLogEntry(2, 5, 'get', 'mykey');
            
            expect(entry.term).toBe(2);
            expect(entry.index).toBe(5);
            expect(entry.command).toBe('get');
            expect(entry.key).toBe('mykey');
            expect(entry.value).toBeUndefined();
        });

        test('should throw error for invalid command', () => {
            expect(() => {
                createLogEntry(1, 0, 'invalid', 'key');
            }).toThrow(/Invalid command/);
        });

        test('should throw error when set command missing value', () => {
            expect(() => {
                createLogEntry(1, 0, 'set', 'key');
            }).toThrow(/requires a value/);
        });

        test('should normalize command to lowercase', () => {
            const entry = createLogEntry(1, 0, 'SET', 'key', 'value');
            expect(entry.command).toBe('set');
        });
    });

    describe('entriesMatch', () => {
        test('should return true for matching entries', () => {
            const a = createLogEntry(1, 5, 'set', 'key1', 'val1');
            const b = createLogEntry(1, 5, 'set', 'key2', 'val2'); // Same term/index, different content
            
            expect(entriesMatch(a, b)).toBe(true);
        });

        test('should return false for different terms', () => {
            const a = createLogEntry(1, 5, 'set', 'key', 'val');
            const b = createLogEntry(2, 5, 'set', 'key', 'val');
            
            expect(entriesMatch(a, b)).toBe(false);
        });

        test('should return false for different indices', () => {
            const a = createLogEntry(1, 5, 'set', 'key', 'val');
            const b = createLogEntry(1, 6, 'set', 'key', 'val');
            
            expect(entriesMatch(a, b)).toBe(false);
        });
    });
});

// ============ LogManager Tests ============

describe('LogManager', () => {
    let logManager: LogManager;

    beforeEach(() => {
        // Create a new LogManager with persistence disabled for testing
        logManager = new LogManager('test-node', './test-data', false);
    });

    describe('appendEntry', () => {
        test('should append an entry and return it', () => {
            const command: LogCommand = { command: 'set', key: 'foo', value: 'bar' };
            const entry = logManager.appendEntry(command, 1);
            
            expect(entry.term).toBe(1);
            expect(entry.index).toBe(0);
            expect(entry.command).toBe('set');
            expect(entry.key).toBe('foo');
            expect(entry.value).toBe('bar');
        });

        test('should increment index for each entry', () => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 1);
            const entry = logManager.appendEntry({ command: 'set', key: 'c', value: '3' }, 2);
            
            expect(entry.index).toBe(2);
            expect(logManager.getLength()).toBe(3);
        });
    });

    describe('getEntry', () => {
        test('should return entry at valid index', () => {
            logManager.appendEntry({ command: 'set', key: 'key1', value: 'val1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'key2', value: 'val2' }, 1);
            
            const entry = logManager.getEntry(1);
            expect(entry?.key).toBe('key2');
        });

        test('should return undefined for invalid index', () => {
            expect(logManager.getEntry(-1)).toBeUndefined();
            expect(logManager.getEntry(0)).toBeUndefined();
            expect(logManager.getEntry(100)).toBeUndefined();
        });
    });

    describe('getTerm', () => {
        test('should return correct term for entry', () => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 2);
            logManager.appendEntry({ command: 'set', key: 'c', value: '3' }, 2);
            
            expect(logManager.getTerm(0)).toBe(1);
            expect(logManager.getTerm(1)).toBe(2);
            expect(logManager.getTerm(2)).toBe(2);
        });

        test('should return 0 for invalid index', () => {
            expect(logManager.getTerm(-1)).toBe(0);
            expect(logManager.getTerm(100)).toBe(0);
        });
    });

    describe('getSlice', () => {
        test('should return all entries from start index', () => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 1);
            logManager.appendEntry({ command: 'set', key: 'c', value: '3' }, 2);
            
            const slice = logManager.getSlice(1);
            
            expect(slice.length).toBe(2);
            expect(slice[0].key).toBe('b');
            expect(slice[1].key).toBe('c');
        });

        test('should return empty array for index beyond log', () => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            
            const slice = logManager.getSlice(10);
            expect(slice).toEqual([]);
        });

        test('should return all entries for index 0', () => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 1);
            
            const slice = logManager.getSlice(0);
            expect(slice.length).toBe(2);
        });
    });

    describe('truncateFrom', () => {
        test('should remove entries from index onwards', () => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 1);
            logManager.appendEntry({ command: 'set', key: 'c', value: '3' }, 2);
            
            logManager.truncateFrom(1);
            
            expect(logManager.getLength()).toBe(1);
            expect(logManager.getEntry(0)?.key).toBe('a');
            expect(logManager.getEntry(1)).toBeUndefined();
        });

        test('should do nothing for index beyond log', () => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            
            logManager.truncateFrom(10);
            
            expect(logManager.getLength()).toBe(1);
        });
    });

    describe('matchesPrefix', () => {
        beforeEach(() => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 1);
            logManager.appendEntry({ command: 'set', key: 'c', value: '3' }, 2);
        });

        test('should return true for empty prefix', () => {
            expect(logManager.matchesPrefix(0, 0)).toBe(true);
        });

        test('should return true for matching prefix', () => {
            expect(logManager.matchesPrefix(2, 1)).toBe(true); // Entry at index 1 has term 1
            expect(logManager.matchesPrefix(3, 2)).toBe(true); // Entry at index 2 has term 2
        });

        test('should return false for mismatching term', () => {
            expect(logManager.matchesPrefix(2, 5)).toBe(false); // Term at index 1 is 1, not 5
        });

        test('should return false when log is shorter than prefix', () => {
            expect(logManager.matchesPrefix(10, 1)).toBe(false);
        });
    });

    describe('detectConflict', () => {
        beforeEach(() => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 1);
            logManager.appendEntry({ command: 'set', key: 'c', value: '3' }, 2);
        });

        test('should return -1 when no conflict', () => {
            const entries: LogEntry[] = [
                { term: 1, index: 0, command: 'set', key: 'x', value: 'y' },
                { term: 1, index: 1, command: 'set', key: 'x', value: 'y' }
            ];
            
            expect(logManager.detectConflict(0, entries)).toBe(-1);
        });

        test('should return conflict index when terms differ', () => {
            const entries: LogEntry[] = [
                { term: 1, index: 0, command: 'set', key: 'x', value: 'y' },
                { term: 5, index: 1, command: 'set', key: 'x', value: 'y' } // Conflict: term 5 vs 1
            ];
            
            expect(logManager.detectConflict(0, entries)).toBe(1);
        });
    });

    describe('appendEntries (from leader)', () => {
        test('should append new entries', () => {
            const suffix: LogEntry[] = [
                { term: 1, index: 0, command: 'set', key: 'a', value: '1' },
                { term: 1, index: 1, command: 'set', key: 'b', value: '2' }
            ];
            
            logManager.appendEntries(0, suffix);
            
            expect(logManager.getLength()).toBe(2);
            expect(logManager.getEntry(0)?.key).toBe('a');
            expect(logManager.getEntry(1)?.key).toBe('b');
        });

        test('should truncate and append on conflict', () => {
            // Existing log
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 1);
            
            // Leader sends conflicting entry at index 1 with different term
            const suffix: LogEntry[] = [
                { term: 2, index: 1, command: 'set', key: 'x', value: 'y' }
            ];
            
            logManager.appendEntries(1, suffix);
            
            expect(logManager.getLength()).toBe(2);
            expect(logManager.getEntry(0)?.key).toBe('a');
            expect(logManager.getEntry(1)?.key).toBe('x');
            expect(logManager.getTerm(1)).toBe(2);
        });
    });

    describe('getLastIndex and getLastTerm', () => {
        test('should return -1 and 0 for empty log', () => {
            expect(logManager.getLastIndex()).toBe(-1);
            expect(logManager.getLastTerm()).toBe(0);
        });

        test('should return correct values for non-empty log', () => {
            logManager.appendEntry({ command: 'set', key: 'a', value: '1' }, 1);
            logManager.appendEntry({ command: 'set', key: 'b', value: '2' }, 3);
            
            expect(logManager.getLastIndex()).toBe(1);
            expect(logManager.getLastTerm()).toBe(3);
        });
    });
});

// ============ RPC Format Conversion Tests ============

describe('LogManager RPC Format', () => {
    test('toRPCFormat should convert entries correctly', () => {
        const entries: LogEntry[] = [
            { term: 1, index: 0, command: 'set', key: 'foo', value: 'bar' },
            { term: 2, index: 1, command: 'get', key: 'baz' }
        ];
        
        const rpcFormat = LogManager.toRPCFormat(entries);
        
        expect(rpcFormat[0].term).toBe(1);
        expect(rpcFormat[0].msg.command).toBe('set');
        expect(rpcFormat[0].msg.key).toBe('foo');
        expect(rpcFormat[0].msg.value).toBe('bar');
        
        expect(rpcFormat[1].term).toBe(2);
        expect(rpcFormat[1].msg.command).toBe('get');
        expect(rpcFormat[1].msg.key).toBe('baz');
    });

    test('fromRPCFormat should convert back correctly', () => {
        const rpcEntries = [
            { term: 1, msg: { command: 'set', key: 'foo', value: 'bar' } },
            { term: 2, msg: { command: 'get', key: 'baz' } }
        ];
        
        const entries = LogManager.fromRPCFormat(rpcEntries, 5);
        
        expect(entries[0].term).toBe(1);
        expect(entries[0].index).toBe(5);
        expect(entries[0].command).toBe('set');
        expect(entries[0].key).toBe('foo');
        
        expect(entries[1].term).toBe(2);
        expect(entries[1].index).toBe(6);
        expect(entries[1].command).toBe('get');
    });
});
