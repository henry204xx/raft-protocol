
/**
 * Log Module Index
 * 
 * This module provides all log-related functionality for the Raft consensus protocol.
 * It includes the LogEntry interface, LogManager class, and utility functions.
 */

export { 
    LogEntry, 
    LogCommand, 
    createLogEntry, 
    serializeLogEntry, 
    deserializeLogEntry, 
    entriesMatch 
} from './LogEntry';

export { LogManager } from './LogManager';
