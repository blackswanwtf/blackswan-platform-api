/*
 * BLACK SWAN PLATFORM API SERVICE
 * ==========================
 *
 * This service provides secure, cost-effective access at scale to the data saved in Firestore for all analyses done by Black Swan:
 *
 * 1. REAL-TIME DATA STREAMING
 *    - Server-Sent Events (SSE) for live BlackSwan and Peak analysis updates
 *    - Firestore real-time listeners for instant data synchronization
 *    - Automatic client updates when new analysis data is available
 *
 * 2. COST-EFFECTIVE DATA ACCESS
 *    - Centralized Firestore queries to reduce client-side reads
 *    - Optimized query patterns with proper indexing
 *    - Selective field filtering to minimize bandwidth usage
 *
 * 3. SECURE ENDPOINTS
 *    - Protected routes for sensitive BlackSwan analysis data
 *    - Rate limiting and security headers
 *    - CORS configuration for web application access
 *
 * 4. HOURLY DATA INTERPOLATION
 *    - Smart filtering for chart data to show hourly snapshots
 *    - Timestamp-based data selection for consistent charting
 *    - Efficient data processing for visualization needs
 */

require("dotenv").config();
const express = require("express");
const admin = require("firebase-admin");
const cors = require("cors");
const helmet = require("helmet");
const rateLimit = require("express-rate-limit");
const compression = require("compression");
const axios = require("axios");

// Initialize Firebase Admin
const serviceAccount = require("./serviceAccountKey.json");
admin.initializeApp({
  credential: admin.credential.cert(serviceAccount),
});

const db = admin.firestore();
const app = express();
const port = process.env.PORT || 3001;

// Security and performance middleware
app.use(helmet());
app.use(compression());
app.use(
  cors({
    origin: "*",
    credentials: true,
  })
);

// Rate limiting
const limiter = rateLimit({
  windowMs: 15 * 60 * 1000, // 15 minutes
  max: 1000, // limit each IP to 1000 requests per windowMs
  message: "Too many requests from this IP, please try again later.",
});
app.use(limiter);

// Body parsing middleware
app.use(express.json({ limit: "10mb" }));
app.use(express.urlencoded({ extended: true, limit: "10mb" }));

// Global data cache with persistent listeners
let blackSwanDataCache = []; // Array of up to 720 records (hourly for 30 days)
let peakDataCache = []; // Array of up to 720 records (hourly for 30 days)

// Cache status tracking
let cacheStatus = {
  blackswan: { initialized: false, lastUpdate: null, count: 0 },
  peak: { initialized: false, lastUpdate: null, count: 0 },
};

// SSE client management
let sseClients = new Set(); // Track all connected SSE clients

// Heartbeat to keep connections alive and detect dead clients
setInterval(() => {
  if (sseClients.size > 0) {
    const heartbeat = ": heartbeat\n\n";
    let deadClients = [];

    sseClients.forEach((client) => {
      try {
        if (!client.destroyed && client.writable && !client.closed) {
          client.write(heartbeat);
        } else {
          deadClients.push(client);
        }
      } catch (error) {
        deadClients.push(client);
      }
    });

    // Clean up dead clients
    if (deadClients.length > 0) {
      deadClients.forEach((client) => sseClients.delete(client));
      console.log(
        `🧹 Heartbeat cleaned up ${deadClients.length} dead connections. Active: ${sseClients.size}`
      );
    }
  }
}, 30000); // Send heartbeat every 30 seconds

// SSE helper function
function formatSSEData(data, event = null) {
  let message = "";
  if (event) {
    message += `event: ${event}\n`;
  }
  message += `data: ${JSON.stringify(data)}\n\n`;
  return message;
}

// Function to broadcast updates to all connected SSE clients
function broadcastToSSEClients(data, event = null) {
  if (sseClients.size === 0) {
    return; // No clients to broadcast to
  }

  const message = formatSSEData(data, event);
  let deadClients = [];
  let successfulBroadcasts = 0;

  sseClients.forEach((client) => {
    try {
      // Check if client is still valid and writable
      if (!client.destroyed && client.writable && !client.closed) {
        client.write(message);
        successfulBroadcasts++;
      } else {
        deadClients.push(client);
      }
    } catch (error) {
      // Only log unexpected broadcast errors (not connection resets)
      if (error.code !== "ECONNRESET" && error.code !== "EPIPE") {
        console.error("❌ Unexpected error broadcasting to SSE client:", error);
      }
      deadClients.push(client);
    }
  });

  // Clean up dead clients silently
  deadClients.forEach((client) => sseClients.delete(client));

  if (successfulBroadcasts > 0) {
    console.log(`📡 Broadcasted update to ${successfulBroadcasts} SSE clients`);
  }

  if (deadClients.length > 0) {
    console.log(`🧹 Cleaned up ${deadClients.length} dead SSE connections`);
  }
}

// Setup persistent real-time listeners with cached data arrays
function setupRealtimeListeners() {
  console.log(
    "🔄 Setting up persistent real-time Firestore listeners with caching..."
  );

  // BlackSwan analysis persistent listener with full data caching
  const blackSwanQuery = db
    .collection("blackswan_analyses")
    .orderBy("createdAt", "desc")
    .limit(720); // 30 days of hourly intervals

  blackSwanQuery.onSnapshot(
    (snapshot) => {
      console.log(`📊 BlackSwan snapshot: ${snapshot.size} documents`);

      // Transform and cache all documents
      blackSwanDataCache = snapshot.docs.map((doc) => {
        const data = doc.data();
        return {
          id: doc.id,
          score: data.blackswan_score || 0,
          confidence: getConfidenceLevel(data.certainty || 0),
          timestamp: data.timestamp
            ? new Date(data.timestamp).getTime()
            : Date.now(),
          analysis: data.analysis || "No analysis available",
          createdAt: data.createdAt,
          // Keep additional fields for flexibility
          reasoning: data.reasoning || [],
          certainty: data.certainty || 0,
          rawAnalysis: data.analysis,
          // New fields for additional information
          currentMarketIndicators: data.current_market_indicators || [],
          primaryRiskFactors: data.primary_risk_factors || [],
        };
      });

      // Update cache status
      cacheStatus.blackswan = {
        initialized: true,
        lastUpdate: Date.now(),
        count: blackSwanDataCache.length,
      };

      console.log(
        `✅ BlackSwan cache updated: ${blackSwanDataCache.length} records`
      );
      if (blackSwanDataCache.length > 0) {
        console.log(
          `📊 Latest BlackSwan score: ${blackSwanDataCache[0].score}`
        );

        // Immediately broadcast to all connected SSE clients
        if (peakDataCache.length > 0) {
          const blackswanScore = blackSwanDataCache[0].score;
          const peakScore = peakDataCache[0].score;
          const marketStatus = calculateMarketStatus(blackswanScore, peakScore);

          // Calculate score changes for broadcast
          const blackswanPreviousScore =
            blackSwanDataCache.length > 1
              ? blackSwanDataCache[1].score
              : blackswanScore;
          const peakPreviousScore =
            peakDataCache.length > 1 ? peakDataCache[1].score : peakScore;
          const blackswanChange = blackswanScore - blackswanPreviousScore;
          const peakChange = peakScore - peakPreviousScore;

          const homeData = {
            blackswan: {
              score: blackswanScore,
              confidence: blackSwanDataCache[0].confidence,
              timestamp: blackSwanDataCache[0].timestamp,
              analysis: blackSwanDataCache[0].analysis,
              reasoning: blackSwanDataCache[0].reasoning,
              currentMarketIndicators:
                blackSwanDataCache[0].currentMarketIndicators,
              primaryRiskFactors: blackSwanDataCache[0].primaryRiskFactors,
              change: blackswanChange,
            },
            peak: {
              score: peakScore,
              timestamp: peakDataCache[0].timestamp,
              summary: peakDataCache[0].summary,
              reasoning: peakDataCache[0].reasoning,
              keyFactors: peakDataCache[0].keyFactors,
              change: peakChange,
            },
            market: {
              signal: marketStatus.signal,
              description: marketStatus.description,
              combinedScore: marketStatus.combinedScore,
              timestamp: marketStatus.timestamp,
            },
            timestamp: Date.now(),
            cacheInfo: {
              blackswanRecords: blackSwanDataCache.length,
              peakRecords: peakDataCache.length,
              lastUpdate: cacheStatus.blackswan.lastUpdate,
            },
          };
          broadcastToSSEClients(homeData, "update");
        }
      }
    },
    (error) => {
      console.error("❌ BlackSwan persistent listener error:", error);
      cacheStatus.blackswan.initialized = false;
    }
  );

  // Peak analysis persistent listener with full data caching
  const peakQuery = db
    .collection("market_peak_analyses")
    .orderBy("createdAt", "desc")
    .limit(720); // 30 days of hourly intervals

  peakQuery.onSnapshot(
    (snapshot) => {
      console.log(`📈 Peak snapshot: ${snapshot.size} documents`);

      // Transform and cache all documents
      peakDataCache = snapshot.docs.map((doc) => {
        const data = doc.data();
        return {
          id: doc.id,
          score: data.score || 0,
          timestamp: data.timestamp
            ? new Date(data.timestamp).getTime()
            : Date.now(),
          summary: data.analysis || "No analysis available",
          createdAt: data.createdAt,
          // Keep additional fields for flexibility
          keyFactors: data.key_factors || [],
          reasoning: data.reasoning || [],
          rawAnalysis: data.analysis,
        };
      });

      // Update cache status
      cacheStatus.peak = {
        initialized: true,
        lastUpdate: Date.now(),
        count: peakDataCache.length,
      };

      console.log(`✅ Peak cache updated: ${peakDataCache.length} records`);
      if (peakDataCache.length > 0) {
        console.log(`📈 Latest Peak score: ${peakDataCache[0].score}`);

        // Immediately broadcast to all connected SSE clients
        if (blackSwanDataCache.length > 0) {
          const blackswanScore = blackSwanDataCache[0].score;
          const peakScore = peakDataCache[0].score;
          const marketStatus = calculateMarketStatus(blackswanScore, peakScore);

          // Calculate score changes for broadcast
          const blackswanPreviousScore =
            blackSwanDataCache.length > 1
              ? blackSwanDataCache[1].score
              : blackswanScore;
          const peakPreviousScore =
            peakDataCache.length > 1 ? peakDataCache[1].score : peakScore;
          const blackswanChange = blackswanScore - blackswanPreviousScore;
          const peakChange = peakScore - peakPreviousScore;

          const homeData = {
            blackswan: {
              score: blackswanScore,
              confidence: blackSwanDataCache[0].confidence,
              timestamp: blackSwanDataCache[0].timestamp,
              analysis: blackSwanDataCache[0].analysis,
              reasoning: blackSwanDataCache[0].reasoning,
              currentMarketIndicators:
                blackSwanDataCache[0].currentMarketIndicators,
              primaryRiskFactors: blackSwanDataCache[0].primaryRiskFactors,
              change: blackswanChange,
            },
            peak: {
              score: peakScore,
              timestamp: peakDataCache[0].timestamp,
              summary: peakDataCache[0].summary,
              reasoning: peakDataCache[0].reasoning,
              keyFactors: peakDataCache[0].keyFactors,
              change: peakChange,
            },
            market: {
              signal: marketStatus.signal,
              description: marketStatus.description,
              combinedScore: marketStatus.combinedScore,
              timestamp: marketStatus.timestamp,
            },
            timestamp: Date.now(),
            cacheInfo: {
              blackswanRecords: blackSwanDataCache.length,
              peakRecords: peakDataCache.length,
              lastUpdate: cacheStatus.peak.lastUpdate,
            },
          };
          broadcastToSSEClients(homeData, "update");
        }
      }
    },
    (error) => {
      console.error("❌ Peak persistent listener error:", error);
      cacheStatus.peak.initialized = false;
    }
  );
}

// Helper function to convert certainty to confidence level
function getConfidenceLevel(certainty) {
  if (certainty >= 90) return "very high";
  if (certainty >= 70) return "high";
  if (certainty >= 50) return "medium";
  if (certainty >= 30) return "low";
  if (certainty >= 10) return "very low";
  return "unknown";
}

// Helper function to filter data for hourly intervals
function filterHourlyData(documents) {
  if (!documents || documents.length === 0) return [];

  // Sort by timestamp ascending (oldest first) for proper chart ordering
  const sortedDocs = documents.sort((a, b) => {
    const timeA = a.timestamp ? new Date(a.timestamp).getTime() : 0;
    const timeB = b.timestamp ? new Date(b.timestamp).getTime() : 0;
    return timeA - timeB;
  });

  const hourlyData = [];
  const hourlyGroups = new Map();

  // Group documents by hour
  for (const doc of sortedDocs) {
    if (!doc.timestamp) continue;

    const date = new Date(doc.timestamp);
    const hourKey = `${date.getFullYear()}-${date.getMonth()}-${date.getDate()}-${date.getHours()}`;

    if (!hourlyGroups.has(hourKey)) {
      hourlyGroups.set(hourKey, []);
    }
    hourlyGroups.get(hourKey).push(doc);
  }

  // For each hour, find the document closest to the hour boundary (XX:00:00)
  for (const [hourKey, docs] of hourlyGroups) {
    const [year, month, day, hour] = hourKey.split("-").map(Number);
    const hourBoundary = new Date(year, month, day, hour, 0, 0, 0).getTime();

    // Find the document with timestamp closest to the hour boundary
    let closestDoc = docs[0];
    let smallestDiff = Math.abs(docs[0].timestamp - hourBoundary);

    for (const doc of docs) {
      const diff = Math.abs(doc.timestamp - hourBoundary);
      if (diff < smallestDiff) {
        smallestDiff = diff;
        closestDoc = doc;
      }
    }

    hourlyData.push(closestDoc);
  }

  // Sort final result by timestamp ascending (oldest first)
  return hourlyData.sort((a, b) => {
    const timeA = a.timestamp ? new Date(a.timestamp).getTime() : 0;
    const timeB = b.timestamp ? new Date(b.timestamp).getTime() : 0;
    return timeA - timeB;
  });
}

// Helper function to calculate 24-hour score statistics
function calculate24HourStats(documents) {
  if (!documents || documents.length === 0) {
    return {
      current: 0,
      highest: 0,
      lowest: 0,
      count: 0,
    };
  }

  // Get timestamp for 24 hours ago
  const twentyFourHoursAgo = Date.now() - 24 * 60 * 60 * 1000;

  // Filter documents from the last 24 hours
  const last24Hours = documents.filter((doc) => {
    return doc.timestamp && doc.timestamp >= twentyFourHoursAgo;
  });

  if (last24Hours.length === 0) {
    return {
      current: documents.length > 0 ? documents[0].score : 0,
      highest: 0,
      lowest: 0,
      count: 0,
    };
  }

  // Calculate statistics
  const scores = last24Hours.map((doc) => doc.score || 0);
  const current = documents.length > 0 ? documents[0].score : 0;
  const highest = Math.max(...scores);
  const lowest = Math.min(...scores);

  return {
    current,
    highest,
    lowest,
    count: last24Hours.length,
  };
}

// Helper function to calculate market status based on BlackSwan + Peak scores
function calculateMarketStatus(blackswanScore, peakScore) {
  const combinedScore = blackswanScore + peakScore;

  let signal, description;

  if (combinedScore <= 30) {
    signal = "BUY";
    description = "Favorable Conditions";
  } else if (combinedScore >= 80) {
    signal = "SELL";
    description = "Get Out ASAP!";
  } else {
    signal = "HOLD";
    description = "Maintain Existing Positions";
  }

  return {
    signal,
    description,
    combinedScore,
    timestamp: Date.now(),
  };
}

// ENDPOINTS

// GET /api/home - SSE stream for home page data (BlackSwan + Peak) using cached data
app.get("/api/home", (req, res) => {
  console.log("📡 Home SSE stream requested");

  // Set SSE headers with improved connection handling
  res.writeHead(200, {
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache, no-transform, no-store, must-revalidate",
    Pragma: "no-cache",
    Expires: "0",
    Connection: "keep-alive",
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET",
    "Access-Control-Allow-Headers":
      "Content-Type, Authorization, X-Requested-With",
    "X-Accel-Buffering": "no", // Disable nginx buffering
    "X-Content-Type-Options": "nosniff",
  });

  // Send keep-alive comment to establish connection
  res.write(": SSE connection established\n\n");

  // Send initial connection message
  res.write(
    formatSSEData(
      {
        message: "Connected to home data stream",
        timestamp: Date.now(),
        status: "connected",
        cacheStatus: cacheStatus,
      },
      "init"
    )
  );

  // Function to send current cached data
  const sendCurrentData = () => {
    if (blackSwanDataCache.length > 0 && peakDataCache.length > 0) {
      const latestBlackSwan = blackSwanDataCache[0];
      const latestPeak = peakDataCache[0];
      const marketStatus = calculateMarketStatus(
        latestBlackSwan.score,
        latestPeak.score
      );

      // Calculate score changes (positive means score went up, negative means score went down)
      const blackswanPreviousScore =
        blackSwanDataCache.length > 1
          ? blackSwanDataCache[1].score
          : latestBlackSwan.score;
      const peakPreviousScore =
        peakDataCache.length > 1 ? peakDataCache[1].score : latestPeak.score;
      const blackswanChange = latestBlackSwan.score - blackswanPreviousScore;
      const peakChange = latestPeak.score - peakPreviousScore;

      const homeData = {
        blackswan: {
          score: latestBlackSwan.score,
          confidence: latestBlackSwan.confidence,
          timestamp: latestBlackSwan.timestamp,
          analysis: latestBlackSwan.analysis,
          reasoning: latestBlackSwan.reasoning,
          currentMarketIndicators: latestBlackSwan.currentMarketIndicators,
          primaryRiskFactors: latestBlackSwan.primaryRiskFactors,
          change: blackswanChange,
        },
        peak: {
          score: latestPeak.score,
          timestamp: latestPeak.timestamp,
          summary: latestPeak.summary,
          reasoning: latestPeak.reasoning,
          keyFactors: latestPeak.keyFactors,
          change: peakChange,
        },
        market: {
          signal: marketStatus.signal,
          description: marketStatus.description,
          combinedScore: marketStatus.combinedScore,
          timestamp: marketStatus.timestamp,
        },
        timestamp: Date.now(),
        cacheInfo: {
          blackswanRecords: blackSwanDataCache.length,
          peakRecords: peakDataCache.length,
          lastUpdate: Math.max(
            cacheStatus.blackswan.lastUpdate || 0,
            cacheStatus.peak.lastUpdate || 0
          ),
        },
      };

      if (!res.destroyed) {
        res.write(formatSSEData(homeData));
      }
    } else {
      // Send empty data while cache is initializing
      if (!res.destroyed) {
        res.write(
          formatSSEData({
            blackswan: {
              score: 0,
              confidence: "unknown",
              timestamp: Date.now(),
              analysis: "Initializing...",
              reasoning: [],
              currentMarketIndicators: [],
              primaryRiskFactors: [],
              change: 0,
            },
            peak: {
              score: 0,
              timestamp: Date.now(),
              summary: "Initializing...",
              reasoning: [],
              keyFactors: [],
              change: 0,
            },
            market: {
              signal: "HOLD",
              description: "Initializing...",
              combinedScore: 0,
              timestamp: Date.now(),
            },
            timestamp: Date.now(),
            status: "initializing",
          })
        );
      }
    }
  };

  // Send current cached data immediately
  sendCurrentData();

  // Register this client for real-time broadcasts
  sseClients.add(res);
  console.log(`📡 SSE client connected. Total clients: ${sseClients.size}`);

  // Track if client has been cleaned up to avoid duplicate cleanup
  let clientCleaned = false;

  const cleanupClient = (reason = "unknown") => {
    if (!clientCleaned && sseClients.has(res)) {
      clientCleaned = true;
      sseClients.delete(res);
      console.log(
        `🔌 SSE client disconnected (${reason}). Total clients: ${sseClients.size}`
      );
    }
  };

  // Handle client disconnect - this is the normal case
  req.on("close", () => {
    cleanupClient("close");
  });

  // Handle client errors - but filter out common/expected errors
  req.on("error", (error) => {
    // ECONNRESET is normal when clients disconnect abruptly (browser refresh, navigation, etc.)
    if (error.code === "ECONNRESET" || error.code === "EPIPE") {
      cleanupClient("connection_reset");
    } else {
      // Only log unexpected errors
      console.error("❌ Unexpected SSE client error:", error);
      cleanupClient("error");
    }
  });
});

// POST /api/blackswan/history - recent 5 historic data points using cached data
app.post("/api/blackswan/history", async (req, res) => {
  try {
    // Check if cache is ready
    if (!cacheStatus.blackswan.initialized || blackSwanDataCache.length === 0) {
      console.log("⚠️ BlackSwan cache not ready yet");
      return res.json([]);
    }

    // Skip the first document (latest) and return the next 5 from cached data
    const historicData = blackSwanDataCache.slice(1, 6).map((item) => ({
      score: item.score,
      confidence: item.confidence,
      timestamp: item.timestamp,
      analysis: item.analysis,
      reasoning: item.reasoning,
      currentMarketIndicators: item.currentMarketIndicators,
      primaryRiskFactors: item.primaryRiskFactors,
    }));

    console.log(
      `✅ Returning ${historicData.length} historic BlackSwan records from cache`
    );
    res.json(historicData);
  } catch (error) {
    console.error("❌ BlackSwan history endpoint error:", error);
    res.status(500).json({ error: "Internal server error" });
  }
});

// POST /api/peak/history - recent 5 historic data points using cached data
app.post("/api/peak/history", async (req, res) => {
  try {
    // Check if cache is ready
    if (!cacheStatus.peak.initialized || peakDataCache.length === 0) {
      console.log("⚠️ Peak cache not ready yet");
      return res.json([]);
    }

    // Skip the first document (latest) and return the next 5 from cached data
    const historicData = peakDataCache.slice(1, 6).map((item) => ({
      score: item.score,
      timestamp: item.timestamp,
      summary: item.summary,
      reasoning: item.reasoning,
      keyFactors: item.keyFactors,
    }));

    console.log(
      `✅ Returning ${historicData.length} historic Peak records from cache`
    );
    res.json(historicData);
  } catch (error) {
    console.error("❌ Peak history endpoint error:", error);
    res.status(500).json({ error: "Internal server error" });
  }
});

// POST /api/blackswan/chart - Historic chart data with hourly interpolation using cached data
app.post("/api/blackswan/chart", async (req, res) => {
  try {
    // Check if cache is ready
    if (!cacheStatus.blackswan.initialized || blackSwanDataCache.length === 0) {
      console.log("⚠️ BlackSwan cache not ready yet");
      return res.json([]);
    }

    // Filter cached data for hourly intervals (already ordered by createdAt desc)
    const allData = blackSwanDataCache
      .map((item) => ({
        score: item.score,
        timestamp: item.timestamp,
      }))
      .filter((item) => item.timestamp); // Only include items with timestamps

    const hourlyData = filterHourlyData(allData);

    console.log(
      `✅ Returning ${hourlyData.length} hourly BlackSwan chart points from cache`
    );
    res.json(hourlyData);
  } catch (error) {
    console.error("❌ BlackSwan chart endpoint error:", error);
    res.status(500).json({ error: "Internal server error" });
  }
});

// POST /api/peak/chart - Historic chart data with hourly interpolation using cached data
app.post("/api/peak/chart", async (req, res) => {
  try {
    // Check if cache is ready
    if (!cacheStatus.peak.initialized || peakDataCache.length === 0) {
      console.log("⚠️ Peak cache not ready yet");
      return res.json([]);
    }

    // Filter cached data for hourly intervals (already ordered by createdAt desc)
    const allData = peakDataCache
      .map((item) => ({
        score: item.score,
        timestamp: item.timestamp,
      }))
      .filter((item) => item.timestamp); // Only include items with timestamps

    const hourlyData = filterHourlyData(allData);

    console.log(
      `✅ Returning ${hourlyData.length} hourly Peak chart points from cache`
    );
    res.json(hourlyData);
  } catch (error) {
    console.error("❌ Peak chart endpoint error:", error);
    res.status(500).json({ error: "Internal server error" });
  }
});

// GET /api/scores/summary - 24-hour score statistics for both Blackswan and Peak Market
app.get("/api/scores/summary", (req, res) => {
  try {
    console.log("📊 Score summary requested");

    // Check if caches are ready
    const blackswanReady =
      cacheStatus.blackswan.initialized && blackSwanDataCache.length > 0;
    const peakReady = cacheStatus.peak.initialized && peakDataCache.length > 0;

    if (!blackswanReady && !peakReady) {
      console.log("⚠️ Neither cache is ready yet");
      return res.json({
        blackswan: {
          current: 0,
          highest: 0,
          lowest: 0,
          dataPoints: 0,
        },
        peak: {
          current: 0,
          highest: 0,
          lowest: 0,
          dataPoints: 0,
        },
        market: {
          signal: "HOLD",
          description: "Initializing...",
          combinedScore: 0,
          timestamp: Date.now(),
        },
        timestamp: Date.now(),
        status: "initializing",
      });
    }

    // Calculate Blackswan 24-hour statistics
    const blackswanStats = blackswanReady
      ? calculate24HourStats(blackSwanDataCache)
      : {
          current: 0,
          highest: 0,
          lowest: 0,
          count: 0,
        };

    // Calculate Peak Market 24-hour statistics
    const peakStats = peakReady
      ? calculate24HourStats(peakDataCache)
      : {
          current: 0,
          highest: 0,
          lowest: 0,
          count: 0,
        };

    // Calculate current market status
    const marketStatus = calculateMarketStatus(
      blackswanStats.current,
      peakStats.current
    );

    const response = {
      blackswan: {
        current: blackswanStats.current,
        highest: blackswanStats.highest,
        lowest: blackswanStats.lowest,
        dataPoints: blackswanStats.count,
      },
      peak: {
        current: peakStats.current,
        highest: peakStats.highest,
        lowest: peakStats.lowest,
        dataPoints: peakStats.count,
      },
      market: {
        signal: marketStatus.signal,
        description: marketStatus.description,
        combinedScore: marketStatus.combinedScore,
        timestamp: marketStatus.timestamp,
      },
      timestamp: Date.now(),
      status: "ready",
      cacheInfo: {
        blackswanInitialized: blackswanReady,
        peakInitialized: peakReady,
        totalBlackswanRecords: blackSwanDataCache.length,
        totalPeakRecords: peakDataCache.length,
      },
    };

    console.log(
      `✅ Returning score summary - Blackswan: ${blackswanStats.current} (${blackswanStats.count} 24h points), Peak: ${peakStats.current} (${peakStats.count} 24h points)`
    );
    res.json(response);
  } catch (error) {
    console.error("❌ Score summary endpoint error:", error);
    res.status(500).json({
      error: "Internal server error",
      timestamp: Date.now(),
    });
  }
});

// GET /api/oracle/stats - Minimal endpoint for oracle services to access current scores
app.get("/api/oracle/stats", (req, res) => {
  try {
    console.log("🔮 Oracle stats requested");

    // Check if caches are ready
    const blackswanReady =
      cacheStatus.blackswan.initialized && blackSwanDataCache.length > 0;
    const peakReady = cacheStatus.peak.initialized && peakDataCache.length > 0;

    // Get current scores, defaulting to 0 if not available
    const blackswanScore = blackswanReady ? blackSwanDataCache[0].score : 0;
    const peakScore = peakReady ? peakDataCache[0].score : 0;

    const response = {
      blackswanScore: blackswanScore,
      marketPeakScore: peakScore,
      timestamp: Date.now(),
      status: blackswanReady && peakReady ? "ready" : "initializing",
    };

    console.log(
      `✅ Returning oracle stats - BlackSwan: ${blackswanScore}, MarketPeak: ${peakScore}`
    );
    res.json(response);
  } catch (error) {
    console.error("❌ Error in oracle stats:", error);
    res.status(500).json({
      blackswanScore: 0,
      marketPeakScore: 0,
      timestamp: Date.now(),
      status: "error",
      error: "Internal server error",
    });
  }
});

// GET /api/oracle/analysis - Full analysis data for oracle services to upload to IPFS
app.get("/api/oracle/analysis", (req, res) => {
  try {
    console.log("🔮 Oracle analysis data requested");

    // Check if caches are ready
    const blackswanReady =
      cacheStatus.blackswan.initialized && blackSwanDataCache.length > 0;
    const peakReady = cacheStatus.peak.initialized && peakDataCache.length > 0;

    if (!blackswanReady || !peakReady) {
      return res.status(503).json({
        error: "Analysis data not available",
        message: "Analysis data is being initialized",
        status: "initializing",
        timestamp: Date.now(),
      });
    }

    const latestBlackSwan = blackSwanDataCache[0];
    const latestPeak = peakDataCache[0];

    const response = {
      blackswan: {
        score: latestBlackSwan.score,
        confidence: latestBlackSwan.confidence,
        certainty: latestBlackSwan.certainty,
        timestamp: latestBlackSwan.timestamp,
        analysis: latestBlackSwan.analysis,
        reasoning: latestBlackSwan.reasoning,
        currentMarketIndicators: latestBlackSwan.currentMarketIndicators,
        primaryRiskFactors: latestBlackSwan.primaryRiskFactors,
      },
      marketPeak: {
        score: latestPeak.score,
        timestamp: latestPeak.timestamp,
        summary: latestPeak.summary,
        keyFactors: latestPeak.keyFactors,
        reasoning: latestPeak.reasoning,
      },
      status: "ready",
      timestamp: Date.now(),
    };

    console.log(
      `✅ Returning full oracle analysis - BlackSwan: ${latestBlackSwan.score}, MarketPeak: ${latestPeak.score}`
    );
    res.json(response);
  } catch (error) {
    console.error("❌ Error in oracle analysis:", error);
    res.status(500).json({
      error: "Internal server error",
      message: error.message,
      status: "error",
      timestamp: Date.now(),
    });
  }
});

// ACP API Endpoints for Agent Commerce Protocol
// These endpoints provide analysis data for ACP agents

// GET /api/acp/1 - Latest BlackSwan analysis with all details
app.get("/api/acp/1", (req, res) => {
  try {
    console.log("🤖 ACP BlackSwan analysis requested");

    if (!cacheStatus.blackswan.initialized || blackSwanDataCache.length === 0) {
      console.log("⚠️ BlackSwan cache not ready yet");
      return res.status(503).json({
        error: "BlackSwan analysis not available",
        message: "Analysis data is being initialized",
      });
    }

    const latest = blackSwanDataCache[0];
    const response = {
      type: "blackswan_analysis",
      score: latest.score,
      confidence: latest.confidence,
      certainty: latest.certainty,
      timestamp: latest.timestamp,
      lastRun: new Date(latest.timestamp).toISOString(),
      analysis: latest.analysis,
      reasoning: latest.reasoning,
      currentMarketIndicators: latest.currentMarketIndicators,
      primaryRiskFactors: latest.primaryRiskFactors,
      factors: {
        marketIndicators: latest.currentMarketIndicators,
        riskFactors: latest.primaryRiskFactors,
        confidence: latest.confidence,
        certainty: latest.certainty,
      },
      metadata: {
        id: latest.id,
        createdAt: latest.createdAt,
        cacheLastUpdate: new Date(
          cacheStatus.blackswan.lastUpdate
        ).toISOString(),
      },
    };

    console.log(
      `✅ Returning latest BlackSwan analysis: score ${latest.score}`
    );
    res.json(response);
  } catch (error) {
    console.error("❌ ACP BlackSwan endpoint error:", error);
    res.status(500).json({ error: "Internal server error" });
  }
});

// GET /api/acp/2 - Latest Market Peak analysis with all details
app.get("/api/acp/2", (req, res) => {
  try {
    console.log("🤖 ACP Market Peak analysis requested");

    if (!cacheStatus.peak.initialized || peakDataCache.length === 0) {
      console.log("⚠️ Peak analysis cache not ready yet");
      return res.status(503).json({
        error: "Market Peak analysis not available",
        message: "Analysis data is being initialized",
      });
    }

    const latest = peakDataCache[0];
    const response = {
      type: "market_peak_analysis",
      score: latest.score,
      confidence: latest.confidence,
      certainty: latest.certainty,
      timestamp: latest.timestamp,
      lastRun: new Date(latest.timestamp).toISOString(),
      analysis: latest.analysis,
      reasoning: latest.reasoning,
      keyFactors: latest.keyFactors,
      factors: {
        keyFactors: latest.keyFactors,
        confidence: latest.confidence,
        certainty: latest.certainty,
      },
      metadata: {
        id: latest.id,
        createdAt: latest.createdAt,
        cacheLastUpdate: new Date(cacheStatus.peak.lastUpdate).toISOString(),
      },
    };

    console.log(
      `✅ Returning latest Market Peak analysis: score ${latest.score}`
    );
    res.json(response);
  } catch (error) {
    console.error("❌ ACP Market Peak endpoint error:", error);
    res.status(500).json({ error: "Internal server error" });
  }
});

// ERC-8004 Agent Identity Endpoints
// These endpoints support the Trustless Agents protocol

// GET /api/agent/blackswan - BlackSwan analysis (ERC-8004 compliant endpoint)
app.get("/api/agent/blackswan", (req, res) => {
  try {
    console.log("🤖 ERC-8004 BlackSwan analysis requested");

    if (!cacheStatus.blackswan.initialized || blackSwanDataCache.length === 0) {
      console.log("⚠️ BlackSwan cache not ready yet");
      return res.status(503).json({
        success: false,
        error: "BlackSwan analysis not available",
        message: "Analysis data is being initialized",
      });
    }

    const latest = blackSwanDataCache[0];
    const previous =
      blackSwanDataCache.length > 1 ? blackSwanDataCache[1] : latest;
    const scoreChange = latest.score - previous.score;

    const response = {
      success: true,
      skillId: "blackswan_analysis",
      data: {
        score: latest.score,
        confidence: latest.confidence,
        certainty: latest.certainty,
        timestamp: latest.timestamp,
        lastRun: new Date(latest.timestamp).toISOString(),
        analysis: latest.analysis,
        reasoning: latest.reasoning,
        currentMarketIndicators: latest.currentMarketIndicators,
        primaryRiskFactors: latest.primaryRiskFactors,
        change: scoreChange,
        trend:
          scoreChange > 0
            ? "increasing"
            : scoreChange < 0
            ? "decreasing"
            : "stable",
      },
      metadata: {
        agentId: "blackswan_ai",
        version: "1.0.0",
        protocol: "ERC-8004",
        cacheLastUpdate: new Date(
          cacheStatus.blackswan.lastUpdate
        ).toISOString(),
        dataPoints: blackSwanDataCache.length,
      },
    };

    console.log(
      `✅ Returning BlackSwan analysis (ERC-8004): score ${latest.score}`
    );
    res.json(response);
  } catch (error) {
    console.error("❌ ERC-8004 BlackSwan endpoint error:", error);
    res.status(500).json({
      success: false,
      error: "Internal server error",
      message: error.message,
    });
  }
});

// GET /api/agent/peak - Market Peak analysis (ERC-8004 compliant endpoint)
app.get("/api/agent/peak", (req, res) => {
  try {
    console.log("🤖 ERC-8004 Market Peak analysis requested");

    if (!cacheStatus.peak.initialized || peakDataCache.length === 0) {
      console.log("⚠️ Peak analysis cache not ready yet");
      return res.status(503).json({
        success: false,
        error: "Market Peak analysis not available",
        message: "Analysis data is being initialized",
      });
    }

    const latest = peakDataCache[0];
    const previous = peakDataCache.length > 1 ? peakDataCache[1] : latest;
    const scoreChange = latest.score - previous.score;

    const response = {
      success: true,
      skillId: "market_peak_analysis",
      data: {
        score: latest.score,
        timestamp: latest.timestamp,
        lastRun: new Date(latest.timestamp).toISOString(),
        summary: latest.summary,
        reasoning: latest.reasoning,
        keyFactors: latest.keyFactors,
        change: scoreChange,
        trend:
          scoreChange > 0
            ? "increasing"
            : scoreChange < 0
            ? "decreasing"
            : "stable",
      },
      metadata: {
        agentId: "blackswan_ai",
        version: "1.0.0",
        protocol: "ERC-8004",
        cacheLastUpdate: new Date(cacheStatus.peak.lastUpdate).toISOString(),
        dataPoints: peakDataCache.length,
      },
    };

    console.log(
      `✅ Returning Market Peak analysis (ERC-8004): score ${latest.score}`
    );
    res.json(response);
  } catch (error) {
    console.error("❌ ERC-8004 Peak endpoint error:", error);
    res.status(500).json({
      success: false,
      error: "Internal server error",
      message: error.message,
    });
  }
});

// GET /api/agent/market-signal - Combined market signal (ERC-8004 compliant endpoint)
app.get("/api/agent/market-signal", (req, res) => {
  try {
    console.log("🤖 ERC-8004 Market Signal requested");

    if (
      !cacheStatus.blackswan.initialized ||
      blackSwanDataCache.length === 0 ||
      !cacheStatus.peak.initialized ||
      peakDataCache.length === 0
    ) {
      console.log("⚠️ Market data cache not ready yet");
      return res.status(503).json({
        success: false,
        error: "Market signal not available",
        message: "Analysis data is being initialized",
      });
    }

    const latestBlackSwan = blackSwanDataCache[0];
    const latestPeak = peakDataCache[0];
    const marketStatus = calculateMarketStatus(
      latestBlackSwan.score,
      latestPeak.score
    );

    // Calculate changes
    const blackswanPreviousScore =
      blackSwanDataCache.length > 1
        ? blackSwanDataCache[1].score
        : latestBlackSwan.score;
    const peakPreviousScore =
      peakDataCache.length > 1 ? peakDataCache[1].score : latestPeak.score;
    const blackswanChange = latestBlackSwan.score - blackswanPreviousScore;
    const peakChange = latestPeak.score - peakPreviousScore;

    const response = {
      success: true,
      skillId: "combined_market_signal",
      data: {
        signal: marketStatus.signal,
        description: marketStatus.description,
        combinedScore: marketStatus.combinedScore,
        timestamp: marketStatus.timestamp,
        components: {
          blackswan: {
            score: latestBlackSwan.score,
            change: blackswanChange,
            confidence: latestBlackSwan.confidence,
          },
          peak: {
            score: latestPeak.score,
            change: peakChange,
          },
        },
        recommendation: getMarketRecommendation(
          marketStatus.signal,
          marketStatus.combinedScore
        ),
      },
      metadata: {
        agentId: "blackswan_ai",
        version: "1.0.0",
        protocol: "ERC-8004",
        lastUpdate: new Date(
          Math.max(
            cacheStatus.blackswan.lastUpdate || 0,
            cacheStatus.peak.lastUpdate || 0
          )
        ).toISOString(),
      },
    };

    console.log(
      `✅ Returning Market Signal (ERC-8004): ${marketStatus.signal} (${marketStatus.combinedScore})`
    );
    res.json(response);
  } catch (error) {
    console.error("❌ ERC-8004 Market Signal endpoint error:", error);
    res.status(500).json({
      success: false,
      error: "Internal server error",
      message: error.message,
    });
  }
});

// Helper function for market recommendations
function getMarketRecommendation(signal, combinedScore) {
  if (signal === "BUY") {
    return {
      action: "BUY",
      confidence: "high",
      rationale:
        "Low risk and peak indicators suggest favorable entry conditions",
      urgency: "low",
    };
  } else if (signal === "SELL") {
    return {
      action: "SELL",
      confidence: "high",
      rationale: "High risk and peak indicators suggest immediate exit",
      urgency: "high",
    };
  } else {
    return {
      action: "HOLD",
      confidence: "medium",
      rationale:
        "Moderate market conditions suggest maintaining current positions",
      urgency: "medium",
    };
  }
}

// GET /api/agent/identity - Agent identity metadata (ERC-8004)
app.get("/api/agent/identity", (req, res) => {
  try {
    console.log("🤖 Agent identity metadata requested");

    const identity = {
      agentId: process.env.AGENT_ID || "pending_registration",
      agentDomain: process.env.AGENT_DOMAIN || "blackswan.wtf",
      agentAddress: process.env.AGENT_ADDRESS || null,
      name: "Black Swan AI",
      version: "1.0.0",
      protocol: "ERC-8004",
      agentCardUrl: `https://${
        process.env.AGENT_DOMAIN || "blackswan.wtf"
      }/.well-known/agent-card.json`,
      status: process.env.AGENT_ID ? "registered" : "pending_registration",
      capabilities: {
        skills: [
          "blackswan_analysis",
          "market_peak_analysis",
          "combined_market_signal",
        ],
        trustModels: ["feedback", "inference-validation", "tee-attestation"],
        supportedNetworks: ["eip155:1", "eip155:8453", "eip155:42161"],
      },
      endpoints: {
        blackswan: "/api/acp/blackswan",
        peak: "/api/acp/peak",
        marketSignal: "/api/acp/market-signal",
        feedback: "/api/agent/feedback",
        validationRequests: "/api/agent/validation-requests",
        validationResponses: "/api/agent/validation-responses",
      },
      registeredAt: process.env.AGENT_REGISTERED_AT || null,
      lastUpdated: new Date().toISOString(),
    };

    res.json(identity);
  } catch (error) {
    console.error("❌ Agent identity endpoint error:", error);
    res.status(500).json({
      error: "Internal server error",
      message: error.message,
    });
  }
});

// GET /api/agent/feedback - Agent feedback data (ERC-8004)
// This endpoint returns feedback data for reputation system
app.get("/api/agent/feedback", async (req, res) => {
  try {
    console.log("🤖 Agent feedback data requested");

    // Query Firestore for feedback data
    // This is a placeholder - actual implementation would query a feedback collection
    const feedbackData = [];

    // Example structure based on ERC-8004:
    // {
    //   FeedbackAuthID: "eip155:1:{authId}",
    //   AgentSkillId: "blackswan_analysis",
    //   TaskId: "task_123",
    //   contextId: "context_456",
    //   Rating: 95,
    //   ProofOfPayment: {},
    //   Data: {}
    // }

    res.json({
      success: true,
      feedback: feedbackData,
      count: feedbackData.length,
      lastUpdated: new Date().toISOString(),
    });
  } catch (error) {
    console.error("❌ Agent feedback endpoint error:", error);
    res.status(500).json({
      success: false,
      error: "Internal server error",
      message: error.message,
    });
  }
});

// GET /api/agent/validation-requests - Validation requests (ERC-8004)
// This endpoint returns validation requests for crypto-economic validation
app.get("/api/agent/validation-requests", async (req, res) => {
  try {
    console.log("🤖 Agent validation requests data requested");

    // This is a placeholder for validation requests
    // Format: DataHash => DataURI mapping
    const validationRequests = {};

    res.json({
      success: true,
      validationRequests: validationRequests,
      count: Object.keys(validationRequests).length,
      lastUpdated: new Date().toISOString(),
    });
  } catch (error) {
    console.error("❌ Agent validation requests endpoint error:", error);
    res.status(500).json({
      success: false,
      error: "Internal server error",
      message: error.message,
    });
  }
});

// GET /api/agent/validation-responses - Validation responses (ERC-8004)
// This endpoint returns validation responses from validators
app.get("/api/agent/validation-responses", async (req, res) => {
  try {
    console.log("🤖 Agent validation responses data requested");

    // This is a placeholder for validation responses
    // Format: DataHash => DataURI mapping with validation results
    const validationResponses = {};

    res.json({
      success: true,
      validationResponses: validationResponses,
      count: Object.keys(validationResponses).length,
      lastUpdated: new Date().toISOString(),
    });
  } catch (error) {
    console.error("❌ Agent validation responses endpoint error:", error);
    res.status(500).json({
      success: false,
      error: "Internal server error",
      message: error.message,
    });
  }
});

// Health check endpoint with cache status
app.get("/health", (req, res) => {
  res.json({
    status: "healthy",
    timestamp: new Date().toISOString(),
    service: "blackswan-platform-api",
    version: "2.0.0", // Updated for cached architecture
    cache: {
      blackswan: {
        initialized: cacheStatus.blackswan.initialized,
        records: blackSwanDataCache.length,
        lastUpdate: cacheStatus.blackswan.lastUpdate
          ? new Date(cacheStatus.blackswan.lastUpdate).toISOString()
          : null,
        latestScore:
          blackSwanDataCache.length > 0 ? blackSwanDataCache[0].score : null,
      },
      peak: {
        initialized: cacheStatus.peak.initialized,
        records: peakDataCache.length,
        lastUpdate: cacheStatus.peak.lastUpdate
          ? new Date(cacheStatus.peak.lastUpdate).toISOString()
          : null,
        latestScore: peakDataCache.length > 0 ? peakDataCache[0].score : null,
      },
    },
  });
});

// Cache status endpoint for debugging
app.get("/api/cache/status", (req, res) => {
  res.json({
    timestamp: new Date().toISOString(),
    cacheStatus,
    sseClients: {
      connected: sseClients.size,
      details: Array.from(sseClients).map((client, index) => ({
        id: index + 1,
        destroyed: client.destroyed,
        writable: client.writable,
      })),
    },
    dataCounts: {
      blackswan: blackSwanDataCache.length,
      peak: peakDataCache.length,
    },
    latestData: {
      blackswan:
        blackSwanDataCache.length > 0
          ? {
              score: blackSwanDataCache[0].score,
              confidence: blackSwanDataCache[0].confidence,
              timestamp: new Date(
                blackSwanDataCache[0].timestamp
              ).toISOString(),
            }
          : null,
      peak:
        peakDataCache.length > 0
          ? {
              score: peakDataCache[0].score,
              timestamp: new Date(peakDataCache[0].timestamp).toISOString(),
            }
          : null,
    },
  });
});

// Error handling middleware
app.use((error, req, res, next) => {
  console.error("❌ Unhandled error:", error);
  res.status(500).json({
    error: "Internal server error",
    timestamp: new Date().toISOString(),
  });
});

// 404 handler
app.use("*", (req, res) => {
  res.status(404).json({
    error: "Endpoint not found",
    path: req.originalUrl,
    timestamp: new Date().toISOString(),
  });
});

// Start server and setup listeners
app.listen(port, () => {
  console.log(`🚀 Black Swan Platform API server running on port ${port}`);
  console.log(`📡 Health check available at http://localhost:${port}/health`);

  // Setup real-time data listeners
  setupRealtimeListeners();

  console.log("✅ Black Swan Platform API service initialized successfully");
});

// Graceful shutdown
process.on("SIGTERM", () => {
  console.log("🛑 SIGTERM received, shutting down gracefully");
  process.exit(0);
});

process.on("SIGINT", () => {
  console.log("🛑 SIGINT received, shutting down gracefully");
  process.exit(0);
});
