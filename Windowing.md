## Window 

A window is an interval [o,c) where o is the opening time intant, and c is the closing time instant.
In Yasper, a window can be implemented using the ```Window Interface```.

```java
public interface Window {
    //opening
    long getO();
    
    //closing
    long getC();
}
```
## Window Operator - cfr. [operators](https://github.com/riccardotommasini/yasper/wiki/Operators)

A window operator is a declarative specification that provides the necessary information for defining windows.
In RSP-QL, a window operator is defined by the triple *(a,b,t0)*, where a=window width, b=sliding parameter, t0 is the initial window point.

```java
public interface WindowOperator {

    String iri();

    boolean named();

    WindowAssigner apply(RegisteredStream s);
}
```

In **Yasper**, the ```WindowOperator ``` interface can be used to collect this declarative definition. It is worth to note that ```WindowOperator ``` is more generic than RSP-QL one.
Indeed, the specification remains internal to the operator definition, and its application to a stream is captured in the homonyms method, where a ```WindowAssigner ``` is instantiated. 

NB: the ```WindowOperator ``` apply method requires a ```RegisteredStream ```, more details about it can be found [here](https://github.com/riccardotommasini/yasper/wiki/Stream-Package).

### Window Assigner

The ```WindowAssigner ``` is the component that implements the windowing logic evaluating the four functional definition presented in the SECRET MODEL as well as in RSP-QL for RDF Streams.

I.E. the ```WindowAssigner``` receives the data from the streams, assigned each element to one or more windows, evaluating the scope w.r.t. the ```Tick```, checks whether is necessary to report w.r.t the ```Report``` implementation and, if necessary, signals the need to for the ```Content``` evaluation.

In **Yasper**, and abstract ```WindowAssigner```  that extends ```java.util.Observable```  is provided. This class, as shown below, implements a method to evaluate the tick and offers two methods to be furtherly implemented. 

- ```windowing``` which implements the actual windowing algorithm;
- ```compute``` which calculates the ```Content```.

Notably, ```WindowAssigner``` is a parametric interface. It is up the the developer to specify the type of the data that flows within the assigner, which is generically data-type agnostic (RDF Graphs, Triples, JSON Documents or Tuples).
 

```java

public abstract class ObservableWindowAssigner<E> extends Observable implements WindowAssigner<E> {

    protected Tick tick;
    protected Report report;
    protected final Time time;
    protected final IRI iri;

    @Override
    public void report_grain(ReportGrain aw) {
        this.aw = aw;
    }

    @Override
    public void notify(E arg, long ts) {
        windowing(arg, ts);
    }

    protected Content<E> tick(long t_e, Window w) {
        TimeFactory.getEvaluationTimeInstants().add(new TimeInstant(t_e));
        Content<E> c = null;
        switch (tick) {
            case TIME_DRIVEN:
                if (t_e > time.getAppTime()) {
                    c = compute(t_e, w);
                }
                break;
            case TUPLE_DRIVEN:
                c = compute(t_e, w);
                break;
            case BATCH_DRIVEN:
            default:
                c = compute(t_e, w);
                break;
        }
        return c;
    }

    protected Content<E> setVisible(long t_e, Window w, Content<E> c) {
        log.debug("Report [" + w.getO() + "," + w.getC() + ") with Content " + c + "");
        setChanged();
        notifyObservers(t_e);
        return c;
    }

    protected abstract Content<E> compute(long t_e, Window w);

    protected abstract void windowing(E arg, long ts);

}
```
A full example implementing WindowOperator and WindowAssigner for the C-SPARQL can be found [here](https://github.com/riccardotommasini/yasper/wiki/Implementing-CSPARQL-Windowing).