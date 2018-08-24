# Stream Processing Engine 
This package contains all the necessary abstractions to processing streaming data.
It wraps the RSP-QL portion that is based on the [SECRET MODEL](https://www.researchgate.net/profile/Nihal_Dindar/publication/220538262_SECRET_A_Model_for_Analysis_of_the_Execution_Semantics_of_Stream_Processing_Systems/links/0fcfd50747e90d3fdd000000.pdf)

*Scope*
*Content*
*Report*
*Tick*

## Package Structure

### Content

This package is used to specify the content of the window as for the SECRET definition.
the method ```coalesce()``` provides a time-agnostic representation of the data inside the window, as it is required by the SECRET MODEL.

In the below implementation, the status is maintained as a List whose content is merged together
upon request.

```java
package it.polimi.yasper.core.spe.content;

public class ContentGraph implements Content<Graph> {
    private List<Graph> elements;

 @Override
    public Graph coalesce() {
        if (elements.size() == 1)
            return elements.get(0);
        else {
            Graph g = RDFUtils.createGraph();
            elements.stream().flatMap(Graph::stream).forEach(g::add);
            return g;
        }
    }

}
```

## Report

This package is used to describe the reporting approach adopted by a given SPE w.r.t. the windowing mechanism it implements.

To represent SECRET definition of the report, we decoupled report implementation and the strategies it employs.


```java
public class ReportImpl implements Report {
    List<ReportingStrategy> strategies = new ArrayList<>();
    @Override
    public boolean report(Window w, Content c, long application_time, long system_time) {
        return strategies.stream().allMatch(strategy -> strategy.match(w, c, tapp, tsys));
    }

}
```
In the SECRET MODEL, the reporting approach is the result of the combination of four strategies.

- ON CONTENT CHANGE, the content is reported anytime it changes
- ON WINDOW CLOSE, the content is reported when the active window closes
- PERIODIC, the content is reported with a period *p*
- NON-EMPTY CONTENT, only non-empty content is reported

To make the reporting extensible, we defined the ```ReportingStrategy``` as an interface, and we included the aforementioned one.

```java
/**
 * Window close (Rwc): reporting is done for t
 * only when the active window closes (i.e., |Scope(t)| = w ).
 **/
public class OnWindowClose implements ReportingStrategy {
    @Override
    public boolean match(Window w, Content c, long tapp, long tsys) {
        return w.getC() < tapp;
    }
}
```

![](https://raw.githubusercontent.com/riccardotommasini/yasper/docs/diagrams/Report.png)

## Windowing

### Window 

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
### Window Operator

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

The Tick dimension in our model defines the condition which drives an SPE
to take action on its input (also referred to as “window state change” or “window re-evaluation” ). Like Report, Tick is also part of a system’s internal execution model.
While some systems react to individual tuples as they arrive, others collectively react to all or subsets of tuples with the same tapp value. During our analysis, we have identified three main ways that different systems “tick”: 
- tuple-driven, where each tuple arrival causes a system to react;
- time-driven, where the progress of tapp causes a system to react;
- batch-driven, where either a new batch arrival or the progress of tapp causes a system to react.
      
All these Tick declinations are captured in ```it.polimi.yasper.core.spe.Tick```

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