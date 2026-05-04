FROM node:20-alpine
WORKDIR /app
COPY notification/package.json ./
RUN npm install --production
COPY notification/src ./src
COPY shared ./shared
EXPOSE 3005
CMD ["node", "src/index.js"]
