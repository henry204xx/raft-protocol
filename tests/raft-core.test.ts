import { RaftNode } from '../src/core/RaftNode';
import { NodeState, NodeConfig, VoteRequest, VoteResponse } from '../src/core/types';
import { createLogger, format, transports } from 'winston';

describe('RaftNode Core', () => {
    const createTestNode = (id: string, peers: any[] = []): RaftNode => {
        const config: NodeConfig = {
            id,
            host: 'localhost',
            port: 5000 + parseInt(id.replace('node', '')),
            peers,
            heartbeatInterval: 100,
            electionTimeoutMin: 200,
            electionTimeoutMax: 300
        };

        const logger = createLogger({
            level: 'error',
            format: format.simple(),
            transports: [new transports.Console()]
        });

        return new RaftNode(config, logger, './test-data', false);
    };

    afterEach(() => {
        // Cleanup
    });

    describe('Initialization', () => {
        test('should start as FOLLOWER', async () => {
            const node = createTestNode('node1');
            await node.start();
            expect(node.getState()).toBe(NodeState.FOLLOWER);
            node.stop();
        });

        test('should initialize with term 0', async () => {
            const node = createTestNode('node1');
            await node.start();
            expect(node.getCurrentTerm()).toBe(0);
            node.stop();
        });
    });

    describe('Election Timeout', () => {
        test('should transition to CANDIDATE after election timeout', (done) => {
            const node = createTestNode('node1', [
                { id: 'node2', host: 'localhost', port: 5002 }
            ]);
            
            node.start();

            setTimeout(() => {
                expect(node.getState()).toBe(NodeState.CANDIDATE);
                expect(node.getCurrentTerm()).toBe(1);
                node.stop();
                done();
            }, 350);
        }, 500);
    });

    describe('Vote Request Handling', () => {
        test('should grant vote to valid candidate', async () => {
            const node = createTestNode('node1');
            await node.start();

            console.log('Before request - Term:', node.getCurrentTerm(), 'VotedFor:', (node as any).votedFor);

            const request: VoteRequest = {
                candidateId: 'node2',
                term: 1,
                logLength: 0,
                lastTerm: 0
            };

            const response = node.handleVoteRequest(request);

            console.log('After request - Term:', node.getCurrentTerm(), 'VotedFor:', (node as any).votedFor);
            console.log('Response:', response);

            expect(response.granted).toBe(true);
            expect(response.term).toBe(1);
            node.stop();
        });

        test('should reject vote for stale term', async () => {
            const node = createTestNode('node1');
            await node.start();
            
            // Manually set higher term
            (node as any).currentTerm = 5;

            const request: VoteRequest = {
                candidateId: 'node2',
                term: 3,
                logLength: 0,
                lastTerm: 0
            };

            const response = node.handleVoteRequest(request);

            expect(response.granted).toBe(false);
            expect(response.term).toBe(5);
            node.stop();
        });

        test('should only vote once per term', async () => {
            const node = createTestNode('node1');
            await node.start();

            const request1: VoteRequest = {
                candidateId: 'node2',
                term: 1,
                logLength: 0,
                lastTerm: 0
            };

            const request2: VoteRequest = {
                candidateId: 'node3',
                term: 1,
                logLength: 0,
                lastTerm: 0
            };

            const response1 = node.handleVoteRequest(request1);
            const response2 = node.handleVoteRequest(request2);

            expect(response1.granted).toBe(true);
            expect(response2.granted).toBe(false);
            node.stop();
        });
    });

    describe('Leader Election', () => {
        test('should become LEADER with majority votes', (done) => {
            const peers = [
                { id: 'node2', host: 'localhost', port: 5002 },
                { id: 'node3', host: 'localhost', port: 5003 }
            ];
            const node = createTestNode('node1', peers);

            // Mock vote responses
            node.on('SendVoteRequest', (peer, request) => {
                const response: VoteResponse = {
                    voterId: peer.id,
                    term: request.term,
                    granted: true
                };
                node.handleVoteResponse(response);
            });

            node.start();

            setTimeout(() => {
                expect(node.getState()).toBe(NodeState.LEADER);
                expect(node.getLeaderId()).toBe('node1');
                node.stop();
                done();
            }, 350);
        }, 500);

        test('should remain CANDIDATE without majority', (done) => {
            const peers = [
                { id: 'node2', host: 'localhost', port: 5002 },
                { id: 'node3', host: 'localhost', port: 5003 },
                { id: 'node4', host: 'localhost', port: 5004 }
            ];
            const node = createTestNode('node1', peers);

            // Mock only one vote (not majority)
            let voteCount = 0;
            node.on('SendVoteRequest', (peer, request) => {
                if (voteCount === 0) {
                    const response: VoteResponse = {
                        voterId: peer.id,
                        term: request.term,
                        granted: true
                    };
                    node.handleVoteResponse(response);
                    voteCount++;
                }
            });

            node.start();

            setTimeout(() => {
                expect(node.getState()).toBe(NodeState.CANDIDATE);
                node.stop();
                done();
            }, 350);
        }, 500);
    });

    describe('Membership Change', () => {
        test('should add new member to cluster', async () => {
            const node = createTestNode('node1');
            await node.start();
            
            // Force become leader
            node.currentRole = NodeState.LEADER;
            node.currentLeader = 'node1';

            const result = await node.addMember('node2', {
                id: 'node2',
                host: 'localhost',
                port: 5002
            });

            expect(result.success).toBe(true);
            expect(node.getClusterMembers().length).toBe(2);
            node.stop();
        });

        test('should remove member from cluster', async () => {
            const peers = [
                { id: 'node2', host: 'localhost', port: 5002 }
            ];
            const node = createTestNode('node1', peers);
            await node.start();
            
            // Force become leader
            node.currentRole = NodeState.LEADER;
            node.currentLeader = 'node1';

            const result = await node.removeMember('node2');

            expect(result.success).toBe(true);
            expect(node.getClusterMembers().length).toBe(1);
            node.stop();
        });

        test('should reject add if not leader', async () => {
            const node = createTestNode('node1');
            await node.start();

            const result = await node.addMember('node2', {
                id: 'node2',
                host: 'localhost',
                port: 5002
            });

            expect(result.success).toBe(false);
            expect(result.error).toContain('Not leader');
            node.stop();
        });
    });
});