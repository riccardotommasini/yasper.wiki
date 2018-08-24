## Time-Varying

```java
public class TimeVaryingGraph implements TimeVarying {

    private final WindowAssigner<Graph> wa;
    private IRI name;
    private Graph graph;

    /**
     * The setTimestamp function merges the element
     * in the content into a single graph
     * and adds it to the current dataset.
     **/
    @Override
    public void materialize(long ts) {
        Content<Graph> content = wa.getContent(ts);
        graph = content.coalesce();
    }

    @Override
    public Object get() {
        return graph;
    }

    @Override
    public String iri() {
        return name.getIRIString();
    }

    @Override
    public boolean named() {
        return name != null;
    }
}
```
## SDS

The SDS is an extension of a SPARQL dataset that contains Time-Varying Graph. 

```java
public interface SDS {

    void add(IRI iri, TimeVarying tvg);

    void add(TimeVarying tvg);

    void materialize(long ts);
}
```

## SDS Manager
 

