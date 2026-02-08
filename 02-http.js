// Typical way to use http
// const http = require(`http`);

// const server = http.createServer((req, res) => {
//     res.end(`Hello World`)
// })

// server.listen(1234, ()=> {
//     console.log(`Server is listening to port 1234`)
// })


// Using Event Emmiter in http
// Using Event Emitter API
const http = require(`http`);
const server = http.createServer();
// emits request event
// subscribe to it / listen for it / respond to it

server.on(`request`, (req, res) => {
    res.end(`Hello Bitch`)
})

server.listen(1234)