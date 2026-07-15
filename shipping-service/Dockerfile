FROM node:20-alpine

RUN apk add --no-cache curl
WORKDIR /app

COPY shipping-service/package*.json ./shipping-service/
RUN cd shipping-service && npm install --omit=dev

COPY shared ./shared
COPY shipping-service ./shipping-service

WORKDIR /app/shipping-service
EXPOSE 3003
CMD ["npm", "start"]
