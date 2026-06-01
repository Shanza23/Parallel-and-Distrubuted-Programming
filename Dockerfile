# Step 1: Node.js alpine image use karein (Size mein choti aur fast hai)
FROM node:18-alpine

# Step 2: Container ke andar work directory set karein
WORKDIR /app

# Step 3: Pehle package.json copy karein (Spelling 'package.json' honi chahiye)
COPY package.json ./

# Step 4: Dependencies install karein
RUN npm install

# Step 5: Baqi saara project code container mein copy karein
COPY . .

# Step 6: Port 3000 open karein (Chat server ke liye)
EXPOSE 3000

# Step 7: Server start karne ki command (Aapka server.js 'server' folder ke andar hai)
CMD ["node", "server/server.js"]