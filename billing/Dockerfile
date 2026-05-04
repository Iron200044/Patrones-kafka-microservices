FROM node:20-alpine
WORKDIR /app
COPY billing/package.json ./
RUN npm install --production
COPY billing/src ./src
COPY shared ./shared
EXPOSE 3002
CMD ["node", "src/index.js"]
