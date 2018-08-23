The stream package contains the necessary abstractions to represent streams of data.

```Stream``` has two metadata
- URI that uniquely identifies the stream on the web
- SCHEMA, which represents the schema of the data in the stream, and by default it is unknown.

```Registered Stream ``` is a stream that has been connected to the engine runtime and, thus, it is "writable", i.e., it has a ```put``` method that one can use to inject the data. 
