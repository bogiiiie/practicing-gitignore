const EventEmitter = require(`events`);

const customEmitter = new EventEmitter(); // You always instantiate it if you wanna use it

// on - listen for an event
// emit = emit/fire/trigger an event

// syntax:
// customEmitter.on(event, (callbackFunction) => {
//     
// })

customEmitter.on(`response`, () => { //this will be called once the response event is triggered by the emit method
    console.log(`data received`)
})


customEmitter.emit(`response`); // this will trigger 

// Output: data received


// Aditional Info: we could have many methods as we want
// that means an event can carry multiple callback function
// make sure that the emit method is the last, not the on method ( it should be in order)

customEmitter.on(`response`, () => { 
    console.log(`second data received`)
})
customEmitter.on(`response`, () => { 
    console.log(`third data received`)
})

customEmitter.emit(`response`);

// Output:
// data received
// second data received
// third data received


// Aditional Info: we can pass an aditional argument besides the event itself in the emit method
customEmitter.on(`greet`, (name, address) => {
    console.log(`Hello, my name is ${name}. I lived in ${address}!`)
})

customEmitter.emit(`greet`, `Stephen`, `California`); // Output: Hello, my name is Stephen. I lived in California!