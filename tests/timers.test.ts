import { RaftTimers } from '../src/core/timers';

describe('RaftTimers', () => {
    let timers: RaftTimers;

    beforeEach(() => {
        timers = new RaftTimers(100, 200, 300);
    });

    afterEach(() => {
        timers.stopAll();
    });

    test('should emit heartbeat events periodically', (done) => {
        let count = 0;

        timers.on('heartbeat', () => {
            count++;
            if (count === 2) {
                timers.stopHeartbeat();
                expect(count).toBe(2);
                done();
            }
        });

        timers.startHeartbeat();
    }, 300);

    test('should emit electionTimeout event', (done) => {
        timers.on('electionTimeout', () => {
            timers.stopElectionTimeout();
            done();
        });

        timers.resetElectionTimeout();
    }, 400);
});