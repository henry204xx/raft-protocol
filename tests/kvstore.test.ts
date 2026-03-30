import KVStore from '../src/app/KVStore';

describe('KVStore', () => {
    let store: KVStore;

    beforeEach(() => {
        store = new KVStore();
        store.reset();
    });

    describe('set and get', () => {
        test('should set and retrieve a value', () => {
            store.set('key1', 'value1');
            expect(store.get('key1')).toBe('value1');
        });

        test('should return empty string for non-existent key', () => {
            expect(store.get('nonexistent')).toBe('');
        });

        test('should overwrite existing value', () => {
            store.set('key1', 'value1');
            store.set('key1', 'value2');
            expect(store.get('key1')).toBe('value2');
        });
    });

    describe('append', () => {
        test('should append to existing value', () => {
            store.set('key1', 'hello');
            store.append('key1', ' world');
            expect(store.get('key1')).toBe('hello world');
        });

        test('should create key with empty string if not exists', () => {
            store.append('key1', 'value');
            expect(store.get('key1')).toBe('value');
        });
    });

    describe('del', () => {
        test('should delete and return existing value', () => {
            store.set('key1', 'value1');
            const deleted = store.del('key1');
            
            expect(deleted).toBe('value1');
            expect(store.get('key1')).toBe('');
        });

        test('should return empty string for non-existent key', () => {
            const deleted = store.del('nonexistent');
            expect(deleted).toBe('');
        });
    });

    describe('strln', () => {
        test('should return length of value', () => {
            store.set('key1', 'hello');
            expect(store.strln('key1')).toBe('5');
        });

        test('should return 0 for non-existent key', () => {
            expect(store.strln('nonexistent')).toBe('0');
        });

        test('should return 0 for empty string', () => {
            store.set('key1', '');
            expect(store.strln('key1')).toBe('0');
        });
    });

    describe('complex operations', () => {
        test('should handle demo scenario', () => {
            store.set('kunci', 'satu');
            store.append('kunci', 'dua');
            
            expect(store.get('kunci')).toBe('satudua');
            expect(store.strln('kunci')).toBe('7');
            
            const deleted = store.del('kunci');
            expect(deleted).toBe('satudua');
            expect(store.get('kunci')).toBe('');
        });
    });
});
