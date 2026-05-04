FROM node:20-alpine
WORKDIR /app
COPY inventory/package.json ./
RUN npm install --production
COPY inventory/src ./src
COPY shared ./shared
EXPOSE 3003
CMD ["node", "src/index.js"]
