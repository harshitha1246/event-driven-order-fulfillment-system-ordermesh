FROM node:20-alpine

RUN apk add --no-cache curl
WORKDIR /app

COPY inventory-service/package*.json ./inventory-service/
RUN cd inventory-service && npm install --omit=dev

COPY shared ./shared
COPY inventory-service ./inventory-service

WORKDIR /app/inventory-service
EXPOSE 3002
CMD ["npm", "start"]
