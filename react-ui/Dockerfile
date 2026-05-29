FROM node:20-alpine

WORKDIR /app

COPY package.json ./
RUN npm install

COPY src ./src

RUN echo '<!DOCTYPE html><html><body><div id="root"></div></body></html>' > public_index.html
RUN mkdir public && mv public_index.html public/index.html

EXPOSE 3000

CMD ["npm", "start"]