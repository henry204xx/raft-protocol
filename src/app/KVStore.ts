import * as fs from 'fs';
import * as path from 'path';

class KVStore {
    private store: Map<string, string>;
    private nodeId: string;
    private storagePath: string;
    private persistEnabled: boolean;

    constructor(nodeId: string = 'default', storagePath: string = './data', persistEnabled: boolean = true) {
        this.nodeId = nodeId;
        this.storagePath = path.join(storagePath, nodeId);
        this.persistEnabled = persistEnabled;
        this.store = new Map<string, string>();

        if (this.persistEnabled) {
            this.ensureStorageDirectory();
            this.loadFromDisk();
        }
    }

    private ensureStorageDirectory(): void {
        const dir = path.dirname(this.getKVFilePath());
        if (!fs.existsSync(dir)) {
            fs.mkdirSync(dir, { recursive: true });
        }
    }

    private getKVFilePath(): string {
        return path.join(this.storagePath, 'kvstore.json');
    }

    private loadFromDisk(): void {
        try {
            const filePath = this.getKVFilePath();
            if (fs.existsSync(filePath)) {
                const data = fs.readFileSync(filePath, 'utf-8');
                const kvData = JSON.parse(data);

                // Load the key-value pairs into memory
                this.store = new Map(Object.entries(kvData));
                console.log(`[KVStore-${this.nodeId}] Loaded ${this.store.size} key-value pairs from disk`);
            }
        } catch (error) {
            console.error(`[KVStore-${this.nodeId}] Failed to load KV store from disk:`, error);
            this.store = new Map<string, string>();
        }
    }

    private saveToDisk(): void {
        if (!this.persistEnabled) return;

        try {
            const filePath = this.getKVFilePath();
            // Convert Map to plain object for JSON serialization
            const kvData = Object.fromEntries(this.store);
            const data = JSON.stringify(kvData, null, 2);
            fs.writeFileSync(filePath, data);
        } catch (error) {
            console.error(`[KVStore-${this.nodeId}] Failed to save KV store to disk:`, error);
        }
    }

    get(key: string): string {
        const value = this.store.get(key);
        return value !== undefined ? value : "";
    }

    set(key: string, value: string): void {
        this.store.set(key, value);
        this.saveToDisk();
    }

    strln(key: string): string {
        const value = this.get(key);
        return value.length.toString();
    }

    del(key: string): string {
        const value = this.get(key);
        if (value !== "") {
            this.store.delete(key);
            this.saveToDisk();
        }
        return value;
    }

    append(key: string, value: string): void {
        const existingValue = this.get(key);
        const newValue = existingValue + value;
        this.set(key, newValue);
    }

    ping(): string {
        return "pong";
    }

    // for testing purposes
    reset(): void {
        this.store = new Map<string, string>();
        this.saveToDisk();
    }
}

export default KVStore;
