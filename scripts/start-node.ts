import { Command } from 'commander'; 
import { RaftNode } from '../src/core/RaftNode';
import { RPCServer } from '../src/rpc/RPCServer';
import { RPCClient } from '../src/rpc/RPCClient';
import { NodeConfig, NodeAddress } from '../src/core/types';
import { createLogger, format, transports } from 'winston';

const program = new Command();

program
  .name('start-node')
  .description('Start a Raft node')
  .version('1.0.0')
  .option('-i, --id <id>', 'Node ID', process.env.NODE_ID)
  .option('-h, --host <host>', 'Node host', process.env.NODE_HOST || 'localhost')
  .option('-p, --port <port>', 'Node port', parseInt, parseInt(process.env.NODE_PORT || '5000'))
  .option('-peers <peers>', 'Comma-separated list of peer addresses (id:host:port,id:host:port)', process.env.PEERS || '')
  .option('--heartbeat <interval>', 'Heartbeat interval in ms', parseInt, 1000)
  .option('--election-min <min>', 'Min election timeout in ms', parseInt, 5000)
  .option('--election-max <max>', 'Max election timeout in ms', parseInt, 10000);

program.parse();

const options = program.opts();

// Fallback to environment variable if CLI flag not provided
const peersString = options.peers || process.env.PEERS || '';
// console.log('DEBUG: PEERS env var:', process.env.PEERS);
// console.log('DEBUG: options.peers:', options.peers);
// console.log('DEBUG: peersString:', peersString);

// Parse peers
const peers: NodeAddress[] = (peersString ? peersString.split(',') : [])
  .map((peer: string) => {
    // console.log('DEBUG: parsing peer:', peer);
    const parts = peer.split(':').map(p => p.trim());
    // console.log('DEBUG: parts:', parts);
    if (parts.length === 3) {
      // Format: id:host:port
      const [id, host, port] = parts;
      const parsed = { id, host, port: parseInt(port) };
      // console.log('DEBUG: parsed 3-part:', parsed);
      return parsed;
    } else if (parts.length === 2) {
      // Format: id:port (assume host is the id for Docker)
      const [id, port] = parts;
      const parsed = { id, host: id, port: parseInt(port) };
      // console.log('DEBUG: parsed 2-part:', parsed);
      return parsed;
    } else {
      throw new Error(`Invalid peer format: ${peer}`);
    }
  })
  
  // Filter out self
  .filter((p: NodeAddress) => {
    const isSelf = p.id !== options.id.trim();
    // console.log('DEBUG: filtering peer:', p, 'isSelf:', isSelf, 'options.id:', options.id);
    return isSelf;
  });

// console.log('DEBUG: final peers array:', peers);

// Create logger
const logger = createLogger({
  level: 'info',
  format: format.combine(
    format.timestamp(),
    format.printf(({ timestamp, level, message }) => `${timestamp} [${level.toUpperCase()}]: ${message}`)
  ),
  transports: [
    new transports.Console(),
    new transports.File({ filename: `logs/${options.id}.log` })
  ]
});

// Log peers for debugging
// logger.debug(`PEERS: ${peersString}`);
// logger.info(`Parsed peers: ${peers.length ? peers.map(p => p.id).join(', ') : 'none'}`);

// Create node config
const config: NodeConfig = {
  id: options.id,
  host: options.host,
  port: options.port,
  peers: peers,
  heartbeatInterval: options.heartbeat,
  electionTimeoutMin: options.electionMin,
  electionTimeoutMax: options.electionMax
};

// Create RaftNode
const raftNode = new RaftNode(config, logger);

// Create RPCServer
const rpcServer = new RPCServer(raftNode, config.host, config.port);

// Create RPCClient for sending requests
const rpcClient = new RPCClient(5000); // 5 second timeout

// Set up event listeners for RaftNode to send RPCs
raftNode.on('SendVoteRequest', async (peer: NodeAddress, request) => {
  try {
    const response = await rpcClient.sendRequestVote(peer, request);
    raftNode.handleVoteResponse(response);
  } catch (error) {
    logger.error(`Failed to send VoteRequest to ${peer.id}: ${error instanceof Error ? error.message : String(error)}`);
  }
});

raftNode.on('SendLogRequest', async (peer: NodeAddress, request) => {
  try {
    const response = await rpcClient.sendAppendEntries(peer, request);
    raftNode.handleLogResponse(response);
  } catch (error) {
    logger.error(`Failed to send AppendEntries to ${peer.id}: ${error instanceof Error ? error.message : String(error)}`);
  }
});

// Handle process termination
process.on('SIGINT', async () => {
  logger.info('Shutting down node...');
  await rpcServer.stop();
  raftNode.stop();
  process.exit(0);
});

process.on('SIGTERM', async () => {
  logger.info('Shutting down node...');
  await rpcServer.stop();
  raftNode.stop();
  process.exit(0);
});

// Start the node
async function startNode() {
  try {
    await rpcServer.start();
    await raftNode.start();
    logger.info(`Node ${config.id} started on ${config.host}:${config.port}`);
    logger.info(`Peers: ${peers.length ? peers.map(p => p.id).join(', ') : 'none'}`);
  } catch (error) {
    logger.error(`Failed to start node: ${error instanceof Error ? error.message : String(error)}`);
    process.exit(1);
  }
}

startNode();