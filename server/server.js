import express from "express";
import "dotenv/config";
import cors from "cors";
import http from "http";
import { connectDB } from "./lib/db.js";
import userRouter from "./routes/userRoutes.js";
import messageRouter from "./routes/messageRoutes.js";
import { Server } from "socket.io";

// Create Express app and HTTP server
const app = express();
const server = http.createServer(app)

// Initialize socket.io server
export const io = new Server(server, {
    cors: {origin: "*"}
})

// Store online users
export const userSocketMap = {}; // { userId: socketId }

// Sends the full online-user list to every client, but coalesces bursts: the first connect or
// disconnect starts a short timer and everything that happens before it fires is covered by one
// broadcast. Previously each connect/disconnect emitted immediately, so N users joining cost N
// broadcasts of an O(N) list to N sockets (O(N^2) work on the server's single thread). The payload
// the client receives is unchanged (the full list); presence updates are delayed by at most
// ONLINE_BROADCAST_DELAY_MS.
const ONLINE_BROADCAST_DELAY_MS = 100;
let onlineBroadcastTimer = null;
function broadcastOnlineUsers(){
    if(onlineBroadcastTimer) return;
    onlineBroadcastTimer = setTimeout(()=>{
        onlineBroadcastTimer = null;
        io.emit("getOnlineUsers", Object.keys(userSocketMap));
    }, ONLINE_BROADCAST_DELAY_MS);
}

// Socket.io connection handler
io.on("connection", (socket)=>{
    const userId = socket.handshake.query.userId;
    console.log("User Connected", userId);

    if(userId) userSocketMap[userId] = socket.id;
    
    // Tell all clients who is online (coalesced, see broadcastOnlineUsers)
    broadcastOnlineUsers();

    socket.on("disconnect", ()=>{
        console.log("User Disconnected", userId);
        delete userSocketMap[userId];
        broadcastOnlineUsers();
    })
})

// Middleware setup
app.use(express.json({limit: "4mb"}));
app.use(cors());


// Routes setup
app.use("/api/status", (req, res)=> res.send("Server is live"));
app.use("/api/auth", userRouter);
app.use("/api/messages", messageRouter)


// Connect to MongoDB
await connectDB();

if(process.env.NODE_ENV !== "production"){
    const PORT = process.env.PORT || 5000;
    server.listen(PORT, ()=> console.log("Server is running on PORT: " + PORT));
}

// Export server for Vervel
export default server;
