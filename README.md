# Raft Protocol Implementation

# MPI_Init - K02

## Anggota Kelompok

| Nama           | NIM        |
|----------------|------------|
|    Noumisyifa Nabila Nareswari            |   13523058         |
|    Sabilul Huda            |   13523072         |
|    Henry Filberto Shenelo	           |   13523108         |

## HOW TO RUN
1. First, build the docker
    ```bash
   docker compose build
   ```
2. To run node and see server logs 
   ```bash
   docker-compose up [node-name]
   ```
   Note: you can run multiple nodes in one command or separate them into multiple commands

3. To run without seeing the logs
   ```bash
   docker-compose up -d [node-name]
   ```
4. There are 6 nodes that are configured in the .yaml (add or remove as needed)
   ```bash
   raft-node1, raft-node2, raft-node3, raft-node4, raft-node5, raft-client, raft-client2
   ```
5. To use client CLI, use the following command
   ```bash
   docker exec -it raft-client npx ts-node src/client/cli.ts
   ```
   Or for the second client:
   ```bash
   docker exec -it raft-client2 npx ts-node src/client/cli.ts

6. To run unit test, 
   ```bash
   npm test
   ```
7. Added raft-node5 to test membership-change. Example to add member
   ```bash
   add_member node5 raft-node5 5000
   ```
## Features

- Heartbeat  
- Leader Election  
- Log Replication  
- Membership Change  
