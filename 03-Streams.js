// Streams - are used to read, write sequentially. basically when we have to handle and manipulate streaming data for example continuous source or a big file, streams come in real handy. in node there are four different types of streams: writable (write data sequentially), readable (read data sequentially), duplex(both read and write data sequentially), transform(data can be modified when writing or reading). just like events, many built in modules in node implements streaming interface and what's also interesting, streams also extends event emitters like the http module. which simply means that we can use events like data and on streams. since streams are somewhat of an advance topic in node. ill try to keep it short and sweet by showing examples of streams without being overwhelmed

// Streams when reading a file:
// when we use syn and async approach in fs module for reading a file, is that we are reading the whole file and setting it in the variable. but if we have a big file. well first of all we are using all that memory. as the file gets biggger, eventually the variable is not going to be good enough, you will get an error that the size is too big nad cannot be place in the string literals
// The solution is using the read stream option

const {createReadStream} = require(`fs`);
// const stream = createReadStream(`./big.txt`);

// This is the class that we created using the method:
// Class: fs.ReadStream#
// Added in: v0.1.93
// Extends: <stream.Readable>
// Instances of <fs.ReadStream> are created and returned using the fs.createReadStream() function.

// Event: 'close'#
// Added in: v0.1.93
// Emitted when the <fs.ReadStream>'s underlying file descriptor has been closed.

// Event: 'open'#
// Added in: v0.1.93
// fd <integer> Integer file descriptor used by the <fs.ReadStream>.
// Emitted when the <fs.ReadStream>'s file descriptor has been opened.

// Event: 'ready'#
// Added in: v9.11.0
// Emitted when the <fs.ReadStream> is ready to be used.

// Fires immediately after 'open'.

// readStream.bytesRead#
// Added in: v6.4.0
// Type: <number>
// The number of bytes that have been read so far.

// readStream.path#
// Added in: v0.1.93
// Type: <string> | <Buffer>
// The path to the file the stream is reading from as specified in the first argument to fs.createReadStream(). If path is passed as a string, then readStream.path will be a string. If path is passed as a <Buffer>, then readStream.path will be a <Buffer>. If fd is specified, then readStream.path will be undefined.

// readStream.pending#
// Added in: v11.2.0, v10.16.0
// Type: <boolean>
// This property is true if the underlying file has not been opened yet, i.e. before the 'ready' event is emitted.

// so basically when you call the createReadStream it will create a ReadStream class, and the read stream class extends the stream.Readable, in which it has the events like `data`, `close`, `error`, `readable`, `pause`

// stream.on(`data`, (chunk) => {
//     console.log(chunk)
// })

// Output: Total of 169kB | instead of reading it as a whole, we do it as chunks that is why there is 3 Data Buffer Objects
// <Buffer 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 30 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 31 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 32 0a 48 65 6c 6c 6f 20 57 6f ... 65486 more bytes>
// <Buffer 57 6f 72 6c 64 20 33 39 32 30 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 33 39 32 31 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 33 39 32 32 0a 48 65 6c 6c 6f ... 65486 more bytes>
// <Buffer 6f 72 6c 64 20 37 37 37 35 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 37 37 37 36 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 37 37 37 37 0a 48 65 6c 6c 6f 20 ... 37786 more bytes>

// Aditional Info
// default 64kB
// last buffer - remainder
// highWaterMark - control size
// const stream = createReqdStream(`./big.txt`, { higherWaterMark: 9000});
// const stream = createReadStream(`./big.txt`, { encoding: `utf8`});

// const stream = createReadStream(`./big.txt`, {highWaterMark: 9000});
// stream.on(`data`, (chunk) => {
//     console.log(chunk)
// })

// Output:
/*<Buffer 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 30 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 31 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 32 0a 48 65 6c 6c 6f 20 57 6f ... 8950 more bytes>
<Buffer 57 6f 72 6c 64 20 35 36 39 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 35 37 30 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 35 37 31 0a 48 65 6c 6c 6f 20 57 6f ... 8950 more bytes>
<Buffer 6c 6c 6f 20 57 6f 72 6c 64 20 31 31 32 34 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 31 31 32 35 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 31 31 32 36 0a 48 ... 8950 more bytes>
<Buffer 6c 64 20 31 36 35 33 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 31 36 35 34 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 31 36 35 35 0a 48 65 6c 6c 6f 20 57 6f ... 8950 more bytes>
<Buffer 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 32 31 38 33 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 32 31 38 34 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 32 31 38 ... 8950 more bytes>
<Buffer 57 6f 72 6c 64 20 32 37 31 32 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 32 37 31 33 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 32 37 31 34 0a 48 65 6c 6c 6f ... 8950 more bytes>
<Buffer 32 34 31 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 33 32 34 32 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 33 32 34 33 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 ... 8950 more bytes>
<Buffer 6c 6f 20 57 6f 72 6c 64 20 33 37 37 31 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 33 37 37 32 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 33 37 37 33 0a 48 65 ... 8950 more bytes>
<Buffer 64 20 34 33 30 30 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 34 33 30 31 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 34 33 30 32 0a 48 65 6c 6c 6f 20 57 6f 72 ... 8950 more bytes>
<Buffer 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 34 38 33 30 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 34 38 33 31 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 34 38 33 32 ... 8950 more bytes>
<Buffer 6f 72 6c 64 20 35 33 35 39 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 35 33 36 30 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 35 33 36 31 0a 48 65 6c 6c 6f 20 ... 8950 more bytes>
<Buffer 38 38 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 35 38 38 39 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 35 38 39 30 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 35 ... 8950 more bytes>
<Buffer 6f 20 57 6f 72 6c 64 20 36 34 31 38 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 36 34 31 39 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 36 34 32 30 0a 48 65 6c ... 8950 more bytes>
<Buffer 20 36 39 34 37 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 36 39 34 38 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 36 39 34 39 0a 48 65 6c 6c 6f 20 57 6f 72 6c ... 8950 more bytes>
<Buffer 65 6c 6c 6f 20 57 6f 72 6c 64 20 37 34 37 37 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 37 34 37 38 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 37 34 37 39 0a ... 8950 more bytes>
<Buffer 72 6c 64 20 38 30 30 36 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 38 30 30 37 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 38 30 30 38 0a 48 65 6c 6c 6f 20 57 ... 8950 more bytes>
<Buffer 35 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 38 35 33 36 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 38 35 33 37 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 38 35 ... 8950 more bytes>
<Buffer 20 57 6f 72 6c 64 20 39 30 36 35 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 39 30 36 36 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 39 30 36 37 0a 48 65 6c 6c ... 8950 more bytes>
<Buffer 39 35 39 34 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 39 35 39 35 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 20 39 35 39 36 0a 48 65 6c 6c 6f 20 57 6f 72 6c 64 ... 6858 more bytes>*/


// const stream = createReadStream(`./big.txt`, {highWaterMark: 90000, encoding: `utf8` });
// stream.on(`data`, (chunk) => {
//     console.log(chunk)
// });

// Output:
// Hello World 8989
// Hello World 8990
// Hello World 8991
// Hello World 8992
// Hello World 8993
// Hello World 8994
// Hello World 8995
// Hello World 8996
// Hello World 8997
// Hello World 8998
// Hello World 8999
// Hello World 9000....


// const stream = createReadStream(`../big.txt`, {highWaterMark: 90000, encoding: `utf8` });
// stream.on(`error`, (err) => {
//     console.log(`Error: `, err)
// });

// Output:
// Error:  [Error: ENOENT: no such file or directory, open 'C:\Users\steph\Downloads\NodeJS-ExpressJS-Backend-Tutorial\big.txt'] {
//   errno: -4058,
//   code: 'ENOENT',
//   syscall: 'open',
//   path: 'C:\\Users\\steph\\Downloads\\NodeJS-ExpressJS-Backend-Tutorial\\big.txt'
// }


// Practical Example:
// const http = require(`http`);
// const fs = require(`fs`);

// http
//     .createServer((req, res) => {
//         const text = fs.readFileSync(`./big.txt`, `utf8`);
//         res.end(text)
//     })
//     .listen(3764);
// Output: renders it in the browser / html:
// Hello World 0 -> Hello World 1000000 (the big.txt is 1.8 mB)


// http
//     .createServer((req, res) => {
//         const fileStream = fs.createReadStream(`./big.txt`, `utf8`);
//         fileStream.on(`open`, () => {
//             fileStream.pipe(res); // pushing from read stream into write stream, that means if we can read data in chunks, we can write data in chunks too
                                    // basically the response header is chunks. so instead of sending our file in one large instance, we are sending it back in chunks
//         })

//         fileStream.on(`error`, (err) => {
//             res.end(err)
//         })
//     })
//     .listen(3764);
