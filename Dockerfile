FROM node:18-slim

RUN apt-get update && apt-get install -y iproute2 iputils-ping && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy package files
COPY package*.json ./

# Install dependencies 
RUN npm ci

# Copy source code
COPY . .

# Build the project
RUN npm run build

# Expose port range for Raft nodes
EXPOSE 5000-5010

# Default command
CMD ["npm", "run", "start:node"]