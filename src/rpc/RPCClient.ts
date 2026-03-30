import * as http from 'http';
import * as https from 'https';
import { URL } from 'url';
import { 
    AppendEntriesRequest, 
    AppendEntriesResponse, 
    RequestVoteRequest, 
    RequestVoteResponse,
    NodeAddress,
    ApplyMembershipRequest,
    ApplyMembershipResponse,
    MembershipChangeResponse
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

export class RPCClient {
    private requestId: number = 0;
    private timeout: number = 5000;
    private activeRequests: number = 0;
    private httpAgent: http.Agent;
    private httpsAgent: https.Agent;

    constructor(timeout?: number) {
        if (timeout) {
            this.timeout = timeout;
        }

        // Create HTTP agents with proper connection pooling
        this.httpAgent = new http.Agent({
            keepAlive: true,
            keepAliveMsecs: 30000,
            maxSockets: 10, // Limit concurrent connections per host
            maxFreeSockets: 5,
            timeout: this.timeout
        });

        this.httpsAgent = new https.Agent({
            keepAlive: true,
            keepAliveMsecs: 30000,
            maxSockets: 10,
            maxFreeSockets: 5,
            timeout: this.timeout
        });
    }

    /**
     * Send RequestVote RPC to a peer node
     */
    async sendRequestVote(
        target: NodeAddress, 
        request: RequestVoteRequest
    ): Promise<RequestVoteResponse> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'RequestVote',
            params: request,
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`RequestVote RPC error: ${response.error.message}`);
        }

        return response.result as RequestVoteResponse;
    }

    // note: append entries are heartbeat + log entries

    /**
     * Send AppendEntries RPC to a peer node
     */
    async sendAppendEntries(
        target: NodeAddress, 
        request: AppendEntriesRequest
    ): Promise<AppendEntriesResponse> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'AppendEntries',
            params: request,
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`AppendEntries RPC error: ${response.error.message}`);
        }

        return response.result as AppendEntriesResponse;
    }

    /**
     * Send a client request (set/get/append/del/strln) to a node
     */
    async sendClientRequest(
        target: NodeAddress,
        command: string,
        key: string,
        value?: string
    ): Promise<any> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'ClientRequest',
            params: { command, key, value },
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`ClientRequest RPC error: ${response.error.message}`);
        }

        const result = response.result;
        if (!result.success && result.error === 'Not leader' && result.leaderAddress) {
            // Redirect to leader
            console.log(`[RPCClient] Redirecting to leader ${result.leaderAddress.host}:${result.leaderAddress.port}`);
            return await this.sendClientRequest(result.leaderAddress, command, key, value);
        }

        return result;
    }

    /**
     * Get status of a node
     */
    async getNodeStatus(target: NodeAddress): Promise<any> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'GetStatus',
            params: {},
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`GetStatus RPC error: ${response.error.message}`);
        }

        return response.result;
    }

    /**
     * Request log entries from a node
     */
    async requestLog(target: NodeAddress): Promise<any> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'RequestLog',
            params: {},
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`RequestLog RPC error: ${response.error.message}`);
        }

        return response.result;
    }

    /**
     * Low-level RPC request sender
     */
    private sendRPCRequest(url: string, request: JSONRPCRequest): Promise<JSONRPCResponse> {
        return new Promise((resolve, reject) => {
            this.activeRequests++;

            const parsedUrl = new URL(url);
            const postData = JSON.stringify(request);

            const options: http.RequestOptions = {
                hostname: parsedUrl.hostname,
                port: parsedUrl.port,
                path: parsedUrl.pathname,
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    'Content-Length': Buffer.byteLength(postData)
                },
                timeout: this.timeout,
                agent: parsedUrl.protocol === 'https:' ? this.httpsAgent : this.httpAgent
            };

            const client = parsedUrl.protocol === 'https:' ? https : http;
            let requestCompleted = false; // Prevent double resolution

            const req = client.request(options, (res) => {
                let responseBody = '';

                res.on('data', (chunk) => {
                    responseBody += chunk.toString();
                });

                res.on('end', () => {
                    if (requestCompleted) return; // Prevent double handling
                    requestCompleted = true;
                    
                    this.activeRequests--;
                    try {
                        const response: JSONRPCResponse = JSON.parse(responseBody);
                        resolve(response);
                    } catch (error) {
                        reject(new Error('Failed to parse RPC response'));
                    }
                });
            });

            req.on('error', (error) => {
                if (requestCompleted) return; // Prevent double handling
                requestCompleted = true;
                
                this.activeRequests--;
                req.abort(); // Immediately abort the request
                reject(new Error(`RPC request failed: ${error.message}`));
            });

            req.on('timeout', () => {
                if (requestCompleted) return; // Prevent double handling
                requestCompleted = true;
                
                this.activeRequests--;
                req.abort(); // Immediately abort the request
                reject(new Error('RPC request timeout'));
            });

            req.write(postData);
            req.end();
        });
    }

    /**
     * Batch send RequestVote to multiple peers
     */
    async broadcastRequestVote(
        peers: NodeAddress[], 
        request: RequestVoteRequest
    ): Promise<Map<string, RequestVoteResponse>> {
        const results = new Map<string, RequestVoteResponse>();
        
        const promises = peers.map(async (peer) => {
            try {
                const response = await this.sendRequestVote(peer, request);
                results.set(peer.id, response);
            } catch (error: any) {
                console.error(`[RPCClient] Failed to send RequestVote to ${peer.id}:`, error.message);
                // Don't add to results on failure
            }
        });

        await Promise.allSettled(promises);
        return results;
    }

    /**
     * Batch send AppendEntries to multiple peers
     */
    async broadcastAppendEntries(
        peers: NodeAddress[], 
        requestMap: Map<string, AppendEntriesRequest>
    ): Promise<Map<string, AppendEntriesResponse>> {
        const results = new Map<string, AppendEntriesResponse>();
        
        const promises = peers.map(async (peer) => {
            const request = requestMap.get(peer.id);
            if (!request) return;

            try {
                const response = await this.sendAppendEntries(peer, request);
                results.set(peer.id, response);
            } catch (error: any) {
                console.error(`[RPCClient] Failed to send AppendEntries to ${peer.id}: ${error.message}`);
                // Don't add to results on failure
            }
        });

        await Promise.allSettled(promises);
        return results;
    }

    /**
     * Send ApplyMembership request to join cluster
     */
    async applyMembership(
        target: NodeAddress,
        request: ApplyMembershipRequest
    ): Promise<ApplyMembershipResponse> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'ApplyMembership',
            params: request,
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`ApplyMembership RPC error: ${response.error.message}`);
        }

        const result = response.result;
        if (!result.success && result.error === 'Not leader' && result.leaderAddress) {
            // Redirect to leader
            console.log(`[RPCClient] Redirecting ApplyMembership to leader ${result.leaderAddress.host}:${result.leaderAddress.port}`);
            return await this.applyMembership(result.leaderAddress, request);
        }

        return result as ApplyMembershipResponse;
    }

    /**
     * Send AddMember request to leader
     */
    async addMember(
        target: NodeAddress,
        nodeId: string,
        nodeAddress: NodeAddress
    ): Promise<MembershipChangeResponse> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'AddMember',
            params: {
                nodeId,
                host: nodeAddress.host,
                port: nodeAddress.port
            },
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`AddMember RPC error: ${response.error.message}`);
        }

        const result = response.result;
        if (!result.success && result.error === 'Not leader' && result.leaderAddress) {
            // Redirect to leader
            console.log(`[RPCClient] Redirecting AddMember to leader ${result.leaderAddress.host}:${result.leaderAddress.port}`);
            return await this.addMember(result.leaderAddress, nodeId, nodeAddress);
        }

        return result as MembershipChangeResponse;
    }

    /**
     * Send RemoveMember request to leader
     */
    async removeMember(
        target: NodeAddress,
        nodeId: string
    ): Promise<MembershipChangeResponse> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'RemoveMember',
            params: { nodeId },
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`RemoveMember RPC error: ${response.error.message}`);
        }

        const result = response.result;
        if (!result.success && result.error === 'Not leader' && result.leaderAddress) {
            // Redirect to leader
            console.log(`[RPCClient] Redirecting RemoveMember to leader ${result.leaderAddress.host}:${result.leaderAddress.port}`);
            return await this.removeMember(result.leaderAddress, nodeId);
        }

        return result as MembershipChangeResponse;
    }

    /**
     * Get cluster members from a node
     */
    async getClusterMembers(target: NodeAddress): Promise<NodeAddress[]> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'GetMembers',
            params: {},
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`GetMembers RPC error: ${response.error.message}`);
        }

        return response.result.members;
    }

    /**
     * Send ChangeMembership request
     */
    async sendMembershipChange(target: NodeAddress, peers: NodeAddress[]): Promise<any> {
        const rpcRequest: JSONRPCRequest = {
            jsonrpc: '2.0',
            method: 'ChangeMembership',
            params: { peers },
            id: ++this.requestId
        };

        const url = `http://${target.host}:${target.port}`;
        const response = await this.sendRPCRequest(url, rpcRequest);
        
        if (response.error) {
            throw new Error(`ChangeMembership RPC error: ${response.error.message}`);
        }

        const result = response.result;
        if (!result.success && result.error === 'Not leader' && result.leaderAddress) {
            // Redirect to leader
            console.log(`[RPCClient] Redirecting ChangeMembership to leader ${result.leaderAddress.host}:${result.leaderAddress.port}`);
            return await this.sendMembershipChange(result.leaderAddress, peers);
        }

        return result;
    }
}
