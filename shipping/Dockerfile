FROM node:20-alpine
WORKDIR /app
COPY shipping/package.json ./
RUN npm install --production
COPY shipping/src ./src
COPY shared ./shared
EXPOSE 3004
CMD ["node", "src/index.js"]
