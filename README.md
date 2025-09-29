# Black Swan Platform API

[![Node.js](https://img.shields.io/badge/Node.js-18.0.0+-green.svg)](https://nodejs.org/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Author](https://img.shields.io/badge/Author-Muhammad%20Bilal%20Motiwala-orange.svg)](https://github.com/bilalmotiwala)

A production-ready, high-performance API service providing secure, real-time access to Black Swan analysis data through Server-Sent Events (SSE) with intelligent caching architecture.

**Author:** Muhammad Bilal Motiwala  
**Project:** Black Swan Platform API  
**Version:** 2.0.0

## 🎯 Overview

The Black Swan Platform API is an orchestration API layer providing cost-effective and scalable access to both the latest and historical analyses of Black Swan agents. It serves as a data distribution layer to be used in web applications, external agents and other backend services for optimized data streams and data delivery.

### Key Features

- **📡 Real-Time Data Streaming**: Server-Sent Events (SSE) for instant BlackSwan and Market Peak analysis updates
- **⚡ High-Performance Caching**: In-memory data caching with 30-day retention and intelligent cache management
- **🛡️ Enterprise Security**: Rate limiting, CORS, Helmet.js, and comprehensive input validation
- **💰 Cost-Effective Architecture**: Centralized Firestore queries reducing client-side read operations
- **🤖 Agent Commerce Protocol**: Specialized endpoints for both autonomous agents data provision and oracle management
- **📊 Comprehensive Analytics**: 24-hour statistics, market signals, and trend analysis
- **🔄 Intelligent Data Processing**: Hourly interpolation, selective filtering, and optimized bandwidth usage
- **🚀 Production Ready**: Docker support, health monitoring, and graceful error handling
- **📈 Real-Time Monitoring**: Performance metrics, connection tracking, and diagnostic endpoints

## 🏗️ Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Web Apps      │    │   Black Swan    │    │   Firestore     │
│   & Clients     │◄──►│   Platform API  │◄──►│   Database      │
│   & Services    │    │                 │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                │
                                ▼
                       ┌─────────────────┐
                       │   In-Memory     │
                       │   Data Cache    │
                       │   (30 days)     │
                       └─────────────────┘
                                │
                                ▼
                       ┌──────────────────┐
                       │   SSE Clients    │
                       │   Management     │
                       │   & Broadcasting │
                       └──────────────────┘
```

## 📋 Project Structure

```
blackswan-platform-api/
├── index.js                   # Main API service implementation
├── serviceAccountKey.json     # Firebase service account credentials
├── package.json              # Dependencies and scripts
├── package-lock.json         # Locked dependency versions
├── .env                      # Environment configuration (not in repo)
├── .gitignore               # Git ignore patterns
└── README.md               # This documentation
```

## 🚀 Quick Start

### Prerequisites

- **Node.js** >= 18.0.0
- **npm** >= 9.0.0
- **Firebase Project** with Firestore enabled
- **Service Account Key** for Firebase Admin SDK

### Installation

1. **Clone and Setup**

   ```bash
   git clone <repository-url>
   cd blackswan-platform-api
   npm install
   ```

2. **Firebase Configuration**

   ```bash
   # Add your Firebase service account key
   # Save as serviceAccountKey.json in the root directory
   ```

3. **Environment Configuration**

   ```bash
   # Create environment file
   touch .env

   # Add your configuration
   nano .env
   ```

   **Environment Variables:**

   ```env
   # Service Configuration
   NODE_ENV=production
   PORT=3001

   # Firebase Configuration (handled via serviceAccountKey.json)
   # No additional Firebase env vars needed

   # Performance Tuning
   MAX_CACHE_SIZE=10000
   HEARTBEAT_INTERVAL=30000

   # Security
   RATE_LIMIT_WINDOW=15
   RATE_LIMIT_MAX=1000
   BODY_LIMIT=10mb
   ```

4. **Start the Service**

   ```bash
   # Production mode
   npm start

   # Development mode (with hot reload)
   npm run dev
   ```

5. **Verify Installation**

   ```bash
   # Check service health
   curl http://localhost:3001/health

   # Get cache status
   curl http://localhost:3001/api/cache/status

   # Test SSE stream
   curl -N http://localhost:3001/api/home
   ```

The service will start on **http://localhost:3001** with real-time Firestore listeners automatically initialized.

## 🔧 Configuration

### Environment Variables

| Variable             | Required | Default       | Description                           |
| -------------------- | -------- | ------------- | ------------------------------------- |
| **Service Config**   |          |               |                                       |
| `NODE_ENV`           | No       | `development` | Environment mode                      |
| `PORT`               | No       | `3001`        | Service HTTP port                     |
| **Performance**      |          |               |                                       |
| `MAX_CACHE_SIZE`     | No       | `10000`       | Maximum cache entries                 |
| `HEARTBEAT_INTERVAL` | No       | `30000`       | SSE heartbeat interval (milliseconds) |
| **Security**         |          |               |                                       |
| `RATE_LIMIT_WINDOW`  | No       | `15`          | Rate limit window (minutes)           |
| `RATE_LIMIT_MAX`     | No       | `1000`        | Max requests per window               |
| `BODY_LIMIT`         | No       | `10mb`        | Request body size limit               |

### Firebase Setup

1. Create a Firebase project at [console.firebase.google.com](https://console.firebase.google.com)
2. Enable Firestore Database
3. Create collections: `blackswan_analyses`, `market_peak_analyses`
4. Generate service account key from Project Settings > Service Accounts
5. Save as `serviceAccountKey.json` in project root

### Data Collections

The service requires these Firestore collections:

- **`blackswan_analyses`**: BlackSwan analysis results (hourly intervals)
- **`market_peak_analyses`**: Market peak analysis results (hourly intervals)

## 📊 API Endpoints

### Real-Time Data Streaming

#### `GET /api/home`

Real-time SSE stream providing combined BlackSwan and Market Peak analysis data.

**Response Format (SSE):**

```javascript
// Initial connection
event: init
data: {"message": "Connected to home data stream", "status": "connected", "timestamp": 1703123456789}

// Data updates
data: {
  "blackswan": {
    "score": 75,
    "confidence": "high",
    "timestamp": 1703123456789,
    "analysis": "Current market conditions indicate elevated black swan probability...",
    "reasoning": ["Increased market volatility", "Unusual correlation patterns"],
    "currentMarketIndicators": ["BTC dominance at 42.5%", "Fear & Greed Index: 25"],
    "primaryRiskFactors": ["Regulatory uncertainty", "Macroeconomic policy shifts"],
    "change": 5
  },
  "peak": {
    "score": 60,
    "timestamp": 1703123456789,
    "summary": "Market momentum indicators suggest mid-cycle phase...",
    "reasoning": ["Bull market indicators showing moderate strength"],
    "keyFactors": ["Bitcoin hash rate at all-time highs", "Institutional adoption increasing"],
    "change": -2
  },
  "market": {
    "signal": "HOLD",
    "description": "Maintain Existing Positions",
    "combinedScore": 135,
    "timestamp": 1703123456789
  },
  "timestamp": 1703123456789
}
```

**Market Signal Logic:**

- **BUY**: Combined score ≤ 30 - "Favorable Conditions"
- **HOLD**: Combined score 31-79 - "Maintain Existing Positions"
- **SELL**: Combined score ≥ 80 - "Get Out ASAP!"

### Historical Data Access

#### `POST /api/blackswan/history`

Returns 5 historic BlackSwan analysis data points (excluding the latest).

**Request Body:**

```json
{}
```

**Response:**

```json
[
  {
    "score": 70,
    "confidence": "high",
    "timestamp": 1703120000000,
    "analysis": "Previous analysis...",
    "reasoning": ["Historical factor 1", "Historical factor 2"],
    "currentMarketIndicators": ["Previous indicator 1"],
    "primaryRiskFactors": ["Previous risk 1"]
  }
]
```

#### `POST /api/peak/history`

Returns 5 historic Market Peak analysis data points (excluding the latest).

**Request Body:**

```json
{}
```

**Response:**

```json
[
  {
    "score": 58,
    "timestamp": 1703120000000,
    "summary": "Previous peak analysis...",
    "reasoning": ["Previous reasoning 1"],
    "keyFactors": ["Previous key factor 1"]
  }
]
```

## 🛠️ Development

### Local Development

```bash
# Install dependencies
npm install

# Start with hot reload
npm run dev

# Manual testing
curl -N http://localhost:3001/api/home

# Check logs
tail -f console.log
```

### Testing Endpoints

```bash
# Test health endpoint
curl http://localhost:3001/health

# Test cache status
curl http://localhost:3001/api/cache/status | jq

# Test SSE stream
curl -N -H "Accept: text/event-stream" http://localhost:3001/api/home

# Test ACP endpoints
curl http://localhost:3001/api/acp/1 | jq
curl http://localhost:3001/api/acp/2 | jq

# Test oracle endpoint
curl http://localhost:3001/api/oracle/stats | jq

# Test summary endpoint
curl http://localhost:3001/api/scores/summary | jq
```

## 🚀 Deployment

### Production Deployment

#### Option 1: Traditional Server

```bash
# Clone to production server
git clone <repository-url>
cd blackswan-platform-api
npm ci --production

# Configure environment
cp .env.example .env
# Edit .env with production values

# Add Firebase service account key
# Copy serviceAccountKey.json to project root

# Install PM2 globally
npm install -g pm2

# Start with PM2
pm2 start index.js --name "blackswan-api"
pm2 startup
pm2 save

# Monitor
pm2 monit
pm2 logs blackswan-api
```

#### Option 2: Docker Deployment

```dockerfile
# Dockerfile
FROM node:18-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci --production

COPY . .

EXPOSE 3001

CMD ["npm", "start"]
```

```bash
# Build and run
docker build -t blackswan-platform-api:latest .
docker run -d -p 3001:3001 \
  -v $(pwd)/serviceAccountKey.json:/app/serviceAccountKey.json \
  --env-file .env \
  --name blackswan-api \
  blackswan-platform-api:latest
```

## 📈 Monitoring & Observability

### Health Monitoring

```bash
# Automated health checks
*/5 * * * * curl -f http://localhost:3001/health || alert_team

# Monitor cache status
watch -n 30 'curl -s http://localhost:3001/api/cache/status | jq ".cacheStatus"'

# Monitor SSE connections
curl -s http://localhost:3001/api/cache/status | jq ".sseClients.connected"

# Check latest scores
curl -s http://localhost:3001/api/oracle/stats | jq
```

## 🐛 Troubleshooting

### Common Issues

#### 1. "Cache not initialized"

```bash
# Check Firestore connection
curl http://localhost:3001/api/cache/status | jq ".cacheStatus"

# Verify service account key
ls -la serviceAccountKey.json

# Check Firebase permissions
# Ensure service account has Firestore read permissions
```

#### 2. "SSE connections dropping"

```bash
# Monitor SSE client count
watch -n 10 'curl -s http://localhost:3001/api/cache/status | jq ".sseClients.connected"'

# Check for network issues
netstat -an | grep :3001

# Review connection logs
grep "SSE client" logs/blackswan-api.log | tail -20
```

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 👨‍💻 Author

**Muhammad Bilal Motiwala**

- GitHub: [@bilalmotiwala](https://github.com/bilalmotiwala)
- Email: [bilal@oaiaolabs.com](mailto:bilal@oaiaolabs.com)

## 🆘 Support

### Getting Help

1. **Documentation**: Review this README and inline code comments
2. **Health Checks**: Use `/health` and `/api/cache/status` endpoints
3. **Logs**: Check service logs for detailed error information
4. **Testing**: Use manual testing commands to validate functionality
5. **GitHub Issues**: Create an issue for bugs or feature requests

### Community Resources

- **Black Swan**: [Official Website](https://blackswan.wtf)
- **Firebase Documentation**: [Firebase Admin SDK](https://firebase.google.com/docs/admin)
- **Express.js**: [Express Framework](https://expressjs.com/)

---

**⚠️ Important Production Notes:**

- **Security**: Keep Firebase service account key secure and never commit to version control
- **Monitoring**: Set up comprehensive monitoring for SSE connections and cache performance
- **Scaling**: Configure appropriate resource limits and auto-scaling policies
- **Updates**: Keep dependencies updated and monitor security advisories
- **Backup**: Implement proper backup strategies for Firestore data
- **Testing**: Always test SSE connections and cache behavior in staging environment

**🚀 Ready to serve real-time financial intelligence!**
