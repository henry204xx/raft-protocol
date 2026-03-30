import * as http from 'http';
import { RaftNode } from '../core/RaftNode';
import { RPCClient } from './RPCClient';
import { 
    AppendEntriesRequest, 
    AppendEntriesResponse, 
    RequestVoteRequest, 
    RequestVoteResponse,
    ApplyMembershipRequest,
    NodeAddress 
} from '../core/types';

interface JSONRPCRequest {
    jsonrpc: string;
    method: string;
    params: any;
    id: number | string;
}

interface JSONRPCResponse {
    jsonrpc: string;
    result?: any;
    error?: {
        code: number;
        message: string;
    };
    id: number | string;
}

export class RPCServer {
    private server: http.Server;
    private raftNode: RaftNode;
    private host: string;
    private port: number;
    private rpcClient: RPCClient;

    constructor(raftNode: RaftNode, host: string, port: number) {
        this.raftNode = raftNode;
        this.host = host;
        this.port = port;
        this.rpcClient = new RPCClient();

        this.server = http.createServer((req, res) => {
            this.handleRequest(req, res);
        });
    }

    start(): Promise<void> {
        return new Promise((resolve) => {
            this.server.listen(this.port, this.host, () => {
                console.log(`[RPCServer] Listening on ${this.host}:${this.port}`);
                resolve();
            });
        });
    }

    stop(): Promise<void> {
        return new Promise((resolve, reject) => {
            this.server.close((err) => {
                if (err) {
                    reject(err);
                } else {
                    console.log(`[RPCServer] Stopped`);
                    resolve();
                }
            });
        });
    }

    private handleRequest(req: http.IncomingMessage, res: http.ServerResponse) {
        // console.log(`[RPCServer-${this.raftNode.getConfig().id}] Received ${req.method} request to ${req.url}`);
        
        if (req.method !== 'POST') {
            res.writeHead(405, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Method not allowed' }));
            return;
        }

        let body = '';
        req.on('data', (chunk) => {
            body += chunk.toString();
        });

        req.on('end', async () => {
            try {
                const rpcRequest: JSONRPCRequest = JSON.parse(body);
                const rpcResponse = await this.processRPCRequest(rpcRequest);
                
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify(rpcResponse));
            } catch (error) {
                const errorResponse: JSONRPCResponse = {
                    jsonrpc: '2.0',
                    error: {
                        code: -32700,
                        message: 'Parse error'
                    },
                    id: null as any
                };
                res.writeHead(400, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify(errorResponse));
            }
        });

        req.on('error', (error) => {
            console.error('[RPCServer] Request error:', error);
            res.writeHead(500, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Internal server error' }));
        });
    }

    private async processRPCRequest(request: JSONRPCRequest): Promise<JSONRPCResponse>{
        const { method, params, id } = request;

        try {
            let result: any;

            switch (method) {
                case 'RequestVote':
                    result = this.handleRequestVote(params as RequestVoteRequest);
                    break;
                
                case 'AppendEntries':
                    result = this.handleAppendEntries(params as AppendEntriesRequest);
                    break;
                
                case 'ClientRequest':
                    result = await this.handleClientRequest(params);
                    break;
                
                case 'GetStatus':
                    result = this.handleGetStatus();
                    break;
                
                case 'ApplyMembership':
                    result = await this.handleApplyMembership(params);
                    break;

                case 'AddMember':
                    result = await this.handleAddMember(params);
                    break;

                case 'RemoveMember':
                    result = await this.handleRemoveMember(params);
                    break;

                case 'GetMembers':
                    result = this.handleGetMembers();
                    break;

                case 'ChangeMembership':
                    result = await this.handleChangeMembership(params);
                    break;

                case 'RequestLog':
                    result = this.handleRequestLog();
                    break;
                
                default:
                    return {
                        jsonrpc: '2.0',
                        error: {
                            code: -32601,
                            message: `Method not found: ${method}`
                        },
                        id
                    };
            }

            return {
                jsonrpc: '2.0',
                result,
                id
            };
        } catch (error: any) {
            return {
                jsonrpc: '2.0',
                error: {
                    code: -32603,
                    message: error.message || 'Internal error'
                },
                id
            };
        }
    }

    private handleRequestVote(request: RequestVoteRequest): RequestVoteResponse {
        return this.raftNode.handleVoteRequest(request);
    }

    private handleAppendEntries(request: AppendEntriesRequest): AppendEntriesResponse {
        return this.raftNode.handleAppendEntries(request);
    }

    private async handleClientRequest(params: any): Promise<any> {
        const { command, key, value } = params;
        console.log(`[RPCServer-${this.raftNode.getConfig().id}] Received ClientRequest: ${command} ${key} ${value}`);
        
        if (!this.raftNode.isLeader()) {
            const leaderId = this.raftNode.getLeaderId();
            console.log(`[RPCServer-${this.raftNode.getConfig().id}] Not leader, returning leader address`);
            if (!leaderId) {
                return {
                    success: false,
                    error: 'No leader available'
                };
            }

            // Find leader address
            const leaderAddress = this.raftNode.getClusterMembers().find(member => member.id === leaderId);
            if (!leaderAddress) {
                return {
                    success: false,
                    error: 'Leader address not found'
                };
            }

            return {
                success: false,
                error: 'Not leader',
                leaderAddress: leaderAddress
            };
        }

        // Broadcast message through Raft consensus
        console.log(`[RPCServer-${this.raftNode.getConfig().id}] Broadcasting message: ${command} ${key} ${value}`);
        
        // Handle read commands immediately
        if (command === 'ping') {
            return { success: true, value: 'pong' };
        } else if (command === 'get') {
            const value = this.raftNode.getKVStore().get(key);
            return { success: true, value };
        } else if (command === 'strln') {
            const value = this.raftNode.getKVStore().strln(key);
            return { success: true, value };
        } else {
            // Write commands: broadcast and wait for commit
            this.raftNode.broadcastMessage({ command, key, value });
            const logLength = this.raftNode.getLogLengthPublic();
            
            // Wait for this entry to be committed
            while (this.raftNode.getCommitLength() < logLength) {
                await new Promise(resolve => setTimeout(resolve, 50));
            }
            
            return { success: true, message: 'Command committed' };
        }
    }

    private handleGetStatus(): any {
        return {
            nodeId: this.raftNode.getConfig().id,
            state: this.raftNode.getState(),
            term: this.raftNode.getCurrentTerm(),
            leaderId: this.raftNode.getLeaderId(),
            commitLength: this.raftNode.getCommitLength(),
            logLength: this.raftNode.getLogLengthPublic(),
            lastApplied: this.raftNode.getLastApplied()
        };
    }

    getAddress(): string {
        return `http://${this.host}:${this.port}`;
    }

    private async handleApplyMembership(params: any): Promise<any> {
        if (!this.raftNode.isLeader()) {
            const leaderId = this.raftNode.getLeaderId();
            if (!leaderId) {
                return {
                    success: false,
                    error: 'No leader available'
                };
            }

            const leaderAddress = this.raftNode.getClusterMembers().find(member => member.id === leaderId);
            if (!leaderAddress) {
                return {
                    success: false,
                    error: 'Leader address not found'
                };
            }

            return {
                success: false,
                error: 'Not leader',
                leaderAddress: leaderAddress
            };
        }

        const request: ApplyMembershipRequest = {
            nodeId: params.nodeId,
            nodeAddress: params.nodeAddress
        };
        console.log(`[RPCServer-${this.raftNode.getConfig().id}] [LEADER] Processing ApplyMembership for ${request.nodeId}`);
        return await this.raftNode.handleApplyMembership(request);
    }

    private async handleAddMember(params: any): Promise<any> {
        if (!this.raftNode.isLeader()) {
            const leaderId = this.raftNode.getLeaderId();
            if (!leaderId) {
                return {
                    success: false,
                    error: 'No leader available'
                };
            }

            const leaderAddress = this.raftNode.getClusterMembers().find(member => member.id === leaderId);
            if (!leaderAddress) {
                return {
                    success: false,
                    error: 'Leader address not found'
                };
            }

            return {
                success: false,
                error: 'Not leader',
                leaderAddress: leaderAddress
            };
        }

        const { nodeId, host, port } = params;
        const nodeAddress: NodeAddress = { id: nodeId, host, port };
        console.log(`[RPCServer-${this.raftNode.getConfig().id}] [LEADER] Processing AddMember for ${nodeId}`);
        return await this.raftNode.addMember(nodeId, nodeAddress);
    }

    private async handleRemoveMember(params: any): Promise<any> {
        if (!this.raftNode.isLeader()) {
            const leaderId = this.raftNode.getLeaderId();
            if (!leaderId) {
                return {
                    success: false,
                    error: 'No leader available'
                };
            }

            const leaderAddress = this.raftNode.getClusterMembers().find(member => member.id === leaderId);
            if (!leaderAddress) {
                return {
                    success: false,
                    error: 'Leader address not found'
                };
            }

            return {
                success: false,
                error: 'Not leader',
                leaderAddress: leaderAddress
            };
        }

        const { nodeId } = params;
        console.log(`[RPCServer-${this.raftNode.getConfig().id}] [LEADER] Processing RemoveMember for ${nodeId}`);
        return await this.raftNode.removeMember(nodeId);
    }

    private handleGetMembers(): any {
        return {
            success: true,
            members: this.raftNode.getClusterMembers()
        };
    }

    private async handleChangeMembership(params: any): Promise<any> {
        if (!this.raftNode.isLeader()) {
            const leaderId = this.raftNode.getLeaderId();
            if (!leaderId) {
                return {
                    success: false,
                    error: 'No leader available'
                };
            }

            const leaderAddress = this.raftNode.getClusterMembers().find(member => member.id === leaderId);
            if (!leaderAddress) {
                return {
                    success: false,
                    error: 'Leader address not found'
                };
            }

            return {
                success: false,
                error: 'Not leader',
                leaderAddress: leaderAddress
            };
        }

        const { peers } = params;
        
        console.log(`[RPCServer-${this.raftNode.getConfig().id}] [LEADER] Processing ChangeMembership with ${peers.length} peers`);
        this.raftNode.broadcastMessage({ 
            command: 'change-membership', 
            key: '', 
            value: JSON.stringify(peers) 
        });
        
        return {
            success: true,
            message: 'Membership change initiated'
        };
    }

    private handleRequestLog(): any {
        return {
            success: true,
            log: this.raftNode.getAllLogEntries()
        };
    }
}
