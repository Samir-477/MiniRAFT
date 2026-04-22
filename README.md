# MiniRAFT - Distributed Consensus Drawing Board

A distributed system implementation using the RAFT consensus algorithm, featuring a real-time collaborative drawing board across multiple replicas.

## Overview

MiniRAFT is a mini implementation of the RAFT distributed consensus algorithm with a practical application: a **distributed drawing board**. Multiple users can draw simultaneously on the same canvas, and the system ensures consistency across all replicas through the RAFT consensus mechanism.

## Architecture

```
┌──────────────┐
│   Frontend   │
│(Drawing App) │
└──────┬───────┘
       │ WebSocket
┌──────▼───────┐
│   Gateway    │ (Port 8080)
└──────┬───────┘
       │ HTTP
   ┌───┴────────┬────────────┬────────────┐
   │            │            │            │
┌──▼──┐     ┌──▼──┐     ┌──▼──┐     ┌──▼──┐
│Repl1│     │Repl2│     │Repl3│     │...  │
│ :3001     │ :3002     │ :3003     │
└─────┘     └─────┘     └─────┘     └──────┘

RAFT Consensus Network
```

## Components

### Gateway (`/gateway`)
- Express.js HTTP server
- WebSocket server for real-time updates
- Routes client requests to leader replica
- Broadcasts drawing strokes to all connected clients
- Serves the frontend UI

### Replicas (`/replica1`, `/replica2`, `/replica3`)
- Node.js servers implementing RAFT algorithm
- Participate in leader election
- Maintain consistent state across the network
- Health check endpoints for monitoring

### Frontend (`/frontend`)
- HTML5 Canvas-based drawing application
- Real-time stroke synchronization via WebSocket
- Color picker and brush size controls
- Connection status indicator

## Features

✨ **RAFT Consensus** - Distributed leader election and log replication  
🎨 **Real-time Collaboration** - Multiple users drawing simultaneously  
🔄 **Automatic Failover** - System continues if replicas fail  
📊 **Health Checks** - Built-in replica monitoring  
🐳 **Docker Support** - Easy deployment with Docker Compose  

## Requirements

- Docker & Docker Compose
- Node.js 18+ (if running without Docker)
- npm

## Installation & Setup

### Option 1: Using Docker Compose (Recommended)

```bash
# Clone the repository
git clone https://github.com/Samir-477/MiniRAFT.git
cd MiniRAFT

# Start all services
docker-compose up

# Application will be available at http://localhost:8080
```

### Option 2: Manual Setup

1. **Install dependencies** for all components:

```bash
cd gateway && npm install
cd ../replica1 && npm install
cd ../replica2 && npm install
cd ../replica3 && npm install
```

2. **Start replica servers** (in separate terminals):

```bash
# Terminal 1
cd replica1
REPLICA_ID=replica1 REPLICA_PORT=3001 PEERS=http://localhost:3002,http://localhost:3003 npm run dev

# Terminal 2
cd replica2
REPLICA_ID=replica2 REPLICA_PORT=3002 PEERS=http://localhost:3001,http://localhost:3003 npm run dev

# Terminal 3
cd replica3
REPLICA_ID=replica3 REPLICA_PORT=3003 PEERS=http://localhost:3001,http://localhost:3002 npm run dev
```

3. **Start the gateway** (in another terminal):

```bash
cd gateway
REPLICA_URLS=http://localhost:3001,http://localhost:3002,http://localhost:3003 npm run dev
```

4. **Access the application**:
   - Open browser: http://localhost:8080

## Usage

1. Open the application in your browser(s)
2. Start drawing on the canvas
3. Your strokes will be synchronized across all connected clients
4. The system maintains consistency even if replicas are unavailable

## Environment Variables

### Gateway
- `PORT` - Gateway server port (default: 8080)
- `REPLICA_URLS` - Comma-separated list of replica URLs

### Replicas
- `REPLICA_ID` - Unique identifier for the replica
- `REPLICA_PORT` - Port for the replica server
- `PEERS` - Comma-separated list of peer replica URLs
- `GATEWAY_URL` - Gateway URL for health checks

## Project Structure

```
.
├── docker-compose.yml      # Docker Compose configuration
├── frontend/
│   └── index.html         # Drawing board UI
├── gateway/
│   ├── index.js          # Gateway server
│   └── package.json
├── replica1/
│   ├── index.js          # Replica 1 with RAFT implementation
│   └── package.json
├── replica2/
│   ├── index.js          # Replica 2 with RAFT implementation
│   └── package.json
└── replica3/
    ├── index.js          # Replica 3 with RAFT implementation
    └── package.json
```

## API Endpoints

### Replicas
- `GET /status` - Get replica status (state, term, voted_for, etc.)
- `POST /append-entries` - RAFT log replication
- `POST /request-vote` - RAFT leader election

### Gateway
- `GET /` - Serve frontend UI
- `WebSocket /ws` - Real-time drawing updates

## RAFT Implementation Details

The system implements the core RAFT algorithm:
- **Leader Election** - Replicas elect a leader via voting
- **Log Replication** - Leader replicates log entries to followers
- **Safety** - Ensures no conflicting entries across replicas
- **Liveness** - System recovers automatically after failures

## Monitoring & Debugging

- Check replica status: `curl http://localhost:3001/status`
- View logs in terminal where services are running
- Docker logs: `docker-compose logs -f replica1`

## Testing

To test the system:

1. Start the application with Docker Compose
2. Open http://localhost:8080 in multiple browsers
3. Draw on the canvas
4. Stop a replica: `docker-compose pause replica1`
5. Continue drawing - system should continue working
6. Restart replica: `docker-compose unpause replica1`

## Performance Considerations

- Latency: Network round-trips for consensus
- Throughput: Limited by leader's network bandwidth
- Scalability: Works well with 3-5 replicas; adjust for larger clusters

## Known Limitations

- Simplified RAFT implementation (educational purpose)
- Single-leader model for drawing operations
- No persistence (data lost on restart)
- Drawing state not persisted across restarts

## Future Enhancements

- [ ] Persistent storage for drawing state
- [ ] Support for more than 3 replicas
- [ ] Drawing undo/redo functionality
- [ ] User authentication and permissions
- [ ] Drawing board export (PNG/SVG)
- [ ] Multi-board support

## Contributors

- Group 13 - Cloud Computing Mini Project

## License

MIT License - See LICENSE file for details

## References

- RAFT Consensus Algorithm: https://raft.github.io/
- Docker Documentation: https://docs.docker.com/
- Express.js: https://expressjs.com/
- WebSocket API: https://developer.mozilla.org/en-US/docs/Web/API/WebSocket

## Support

For issues or questions, please open an issue in the GitHub repository.

---

**Happy Collaborative Drawing! 🎨**
