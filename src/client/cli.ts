import * as readline from 'readline';
import { RPCClient } from '../rpc/RPCClient';
import { NodeAddress } from '../core/types';

// Configure the target node (default to raft-node1:5000 for bridge network)
let targetNode: NodeAddress = {
  id: 'node1', // Can be any, as RPC will handle forwarding
  host: process.env.RAFT_HOST || 'raft-node1',
  port: parseInt(process.env.RAFT_PORT || '5000')
};

const client = new RPCClient(30000); // 30 second timeout

// Create readline interface
const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
  prompt: `raft-kv (${targetNode.host}:${targetNode.port})> `
});

// Helper function to send client request
async function sendClientRequest(command: string, key: string, value?: string) {
  try {
    const response = await client.sendClientRequest(targetNode, command, key, value);

    if (response.success) {
      if (command === 'del') {
        console.log(response.value ? 'Success' : '');
      } else if (command === 'get' || command === 'strln' || command === 'ping') {
        console.log(response.value || '');
      } else {
        console.log('Success');
      }
    } else {
      console.log('Error:', response.error || 'Unknown error');
      if (response.leaderId) {
        console.log(`Leader is: ${response.leaderId}`);
      }
    }
  } catch (error) {
    console.error('RPC Error:', error instanceof Error ? error.message : String(error));
  }
}

// Helper function to get node status
async function getNodeStatus() {
  try {
    const response = await client.getNodeStatus(targetNode);
    console.log('Node Status:', JSON.stringify(response, null, 2));
  } catch (error) {
    console.error('RPC Error:', error instanceof Error ? error.message : String(error));
  }
}

// Helper function to request log entries
async function requestLog() {
  try {
    const response = await client.requestLog(targetNode);
    
    if (response.success && Array.isArray(response.log)) {
      
      const formattedLog = response.log.map((entry: any) => {
        let displayValue = entry.value;

        if (entry.command === 'change-membership' && entry.value) {
          try {
            displayValue = JSON.parse(entry.value);
          } catch (e) {
            displayValue = entry.value;
          }
        }

        return {
          term: entry.term,
          index: entry.index,
          command: entry.command.toUpperCase(),
          key: entry.key,
          value: displayValue
        };
      });

      console.table(formattedLog); 
    } else {
      console.log('Log Entries:', JSON.stringify(response, null, 2));
    }
  } catch (error) {
    console.error('RPC Error:', error instanceof Error ? error.message : String(error));
  }
}

// Helper function to add member
async function addMember(nodeId: string, host: string, port: number) {
  try {
    const response = await client.addMember(targetNode, nodeId, { id: nodeId, host, port });
    console.log('Add Member Result:', JSON.stringify(response, null, 2));
  } catch (error) {
    console.error('RPC Error:', error instanceof Error ? error.message : String(error));
  }
}

// Helper function to remove member
async function removeMember(nodeId: string) {
  try {
    const response = await client.removeMember(targetNode, nodeId);
    console.log('Remove Member Result:', JSON.stringify(response, null, 2));
  } catch (error) {
    console.error('RPC Error:', error instanceof Error ? error.message : String(error));
  }
}

// Parse and execute command
async function executeCommand(input: string) {
  const trimmed = input.trim();
  const hasParen = trimmed.includes('(');
  let command;
  if (hasParen) {
    command = trimmed.split('(')[0]?.toLowerCase();
  } else {
    command = trimmed.split(/\s+/)[0]?.toLowerCase();
  }

  if (!command) return;

  switch (command) {
    case 'ping':
      if (trimmed !== 'ping') {
        console.log('Usage: ping');
        return;
      }
      await sendClientRequest('ping', '');
      break;

    case 'set':
      const setMatch = trimmed.match(/^set\("([^"]*)",\s*"([^"]*)"\)$/);
      if (!setMatch) {
        console.log('Usage: set("key", "value")');
        return;
      }
      await sendClientRequest('set', setMatch[1], setMatch[2]);
      break;

    case 'get':
      const getMatch = trimmed.match(/^get\("([^"]*)"\)$/);
      if (!getMatch) {
        console.log('Usage: get("key")');
        return;
      }
      await sendClientRequest('get', getMatch[1]);
      break;

    case 'append':
      const appendMatch = trimmed.match(/^append\("([^"]*)",\s*"([^"]*)"\)$/);
      if (!appendMatch) {
        console.log('Usage: append("key", "value")');
        return;
      }
      await sendClientRequest('append', appendMatch[1], appendMatch[2]);
      break;

    case 'del':
      const delMatch = trimmed.match(/^del\("([^"]*)"\)$/);
      if (!delMatch) {
        console.log('Usage: del("key")');
        return;
      }
      await sendClientRequest('del', delMatch[1]);
      break;

    case 'strln':
      const strlnMatch = trimmed.match(/^strln\("([^"]*)"\)$/);
      if (!strlnMatch) {
        console.log('Usage: strln("key")');
        return;
      }
      await sendClientRequest('strln', strlnMatch[1]);
      break;

    case 'request_log':
    case 'log':
      if (trimmed !== 'request_log' && trimmed !== 'log') {
        console.log('Usage: request_log or log');
        return;
      }
      await requestLog();
      break;

    case 'add_member':
      const parts = trimmed.split(/\s+/);
      if (parts.length < 4) {
        console.log('Usage: add_member <nodeId> <host> <port>');
        return;
      }
      const nodeId = parts[1];
      const host = parts[2];
      const port = parseInt(parts[3]);
      if (isNaN(port)) {
        console.log('Invalid port number');
        return;
      }
      await addMember(nodeId, host, port);
      break;

    case 'remove_member':
      const rmParts = trimmed.split(/\s+/);
      if (rmParts.length < 2) {
        console.log('Usage: remove_member <nodeId>');
        return;
      }
      await removeMember(rmParts[1]);
      break;

    case 'connect':
      const connParts = trimmed.split(/\s+/);
      if (connParts.length < 2) {
        console.log('Usage: connect <host>:<port> (e.g., raft-node1:5000, raft-node2:5000)');
        return;
      }
      const target = connParts[1];
      if (target.includes(':')) {
        const [host, portStr] = target.split(':');
        const port = parseInt(portStr);
        if (isNaN(port)) {
          console.log('Invalid port number');
          return;
        }
        targetNode = { id: `node-${port}`, host, port };
        console.log(`Connected to: ${host}:${port}`);
        rl.setPrompt(`raft-kv (${targetNode.host}:${targetNode.port})> `);
      } else {
        console.log('Usage: connect <host>:<port> (e.g., raft-node1:5000, raft-node2:5000)');
        return;
      }
      break;

    case 'status':
      if (trimmed !== 'status') {
        console.log('Usage: status');
        return;
      }
      await getNodeStatus();
      break;

    case 'help':
    case 'h':
    case '?':
      console.log('\nAvailable commands:');
      console.log('  ping                    - Ping the cluster');
      console.log('  set("key", "value")     - Set a key-value pair');
      console.log('  get("key")              - Get value for a key');
      console.log('  append("key", "value")  - Append value to existing key');
      console.log('  del("key")              - Delete a key');
      console.log('  strln("key")            - Get string length of key value');
      console.log('  request_log             - Request log entries from the node');
      console.log('  add_member <id> <host> <port> - Add a new member to the cluster');
      console.log('  remove_member <id>      - Remove a member from the cluster');
      console.log('  connect <host>:<port>   - Connect to a specific node (e.g., raft-node1:5000, raft-node2:5000)');
      console.log('  status                  - Get node status');
      console.log('  help                    - Show this help');
      console.log('  exit                    - Exit the CLI');
      console.log('');
      break;

    case 'exit':
    case 'quit':
    case 'q':
      console.log('Goodbye!');
      rl.close();
      process.exit(0);
      break;

    default:
      console.log(`Unknown command: ${command}`);
      console.log('Type "help" for available commands');
  }
}

console.log('Raft KV Store CLI');
console.log('Type "help" for available commands, "exit" to quit');
console.log(`Connected to: ${targetNode.host}:${targetNode.port}`);
console.log('');

rl.prompt();

rl.on('line', async (input) => {
  await executeCommand(input);
  rl.prompt();
});

rl.on('close', () => {
  console.log('\nGoodbye!');
  process.exit(0);
});