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

## Tick

The Tick dimension in our model defines the condition which drives an SPE
to take action on its input (also referred to as “window state change” or “window re-evaluation” ). Like Report, Tick is also part of a system’s internal execution model.
While some systems react to individual tuples as they arrive, others collectively react to all or subsets of tuples with the same tapp value. During our analysis, we have identified three main ways that different systems “tick”: 
- tuple-driven, where each tuple arrival causes a system to react;
- time-driven, where the progress of tapp causes a system to react;
- batch-driven, where either a new batch arrival or the progress of tapp causes a system to react.
      
All these Tick declinations are captured in ```it.polimi.yasper.core.spe.Tick```

The ```Ticker``` interface when implemented applies the tick logic.

An example of Ticker, which uses the and the ```WindowAssigner``` `Tick` enumeration, is presented below.

```java
public class TickerImpl<E> implements Ticker<E> {

    @Setter
    private WindowAssigner<E> wa;

    @Override
    public Content<E> tick(long t_e, Window w) {
        TimeFactory.getEvaluationTimeInstants().add(new TimeInstant(t_e));
        switch (wa.tick()) {
            case TIME_DRIVEN:
                if (t_e > wa.time().getAppTime()) {
                    return wa.compute(t_e, w);
                }
            case TUPLE_DRIVEN:
                return wa.compute(t_e, w);
            case BATCH_DRIVEN:
            default:
                return wa.compute(t_e, w);
        }
    }
} 
```
## Scope

Scope is not reified yet, working in progress.