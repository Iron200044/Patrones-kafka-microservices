FROM node:20-alpine
WORKDIR /app
COPY ordering/package.json ./
RUN npm install --production
COPY ordering/src ./src
COPY shared ./shared
EXPOSE 3001
CMD ["node", "src/index.js"]
