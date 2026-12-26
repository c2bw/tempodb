defmodule TempoDB.Rollups do
  @moduledoc """
  Summaries that make charts of long ranges fast, and that can outlive the points.

      {TempoDB,
       name: MyApp.Metrics,
       path: "./data/metrics",
       retention: {:days, 30},
       rollups: [
         {"cpu", {:minutes, 5}},
         {"cpu", {:hours, 1}, retention: {:days, 730}}
       ]}

  A rollup keeps the count, sum, minimum and maximum of each field that holds numbers, for each
  window and series, and what `:increase` needs: the first and the last value, and how much it rose between them.
  A series is a combination of all tags.

  ## Queries use them on their own

  There is nothing to change in a query. `TempoDB.query/3` uses a rollup for an aggregate when
  that gives **exactly the same**: `:interval` is a multiple of the window, or there is none, and
  the fields hold numbers. Filters and groups by any tags are fine. It adds points that came after the last refresh, late
  ones too, and reads the points themselves at the ends of a range that cuts through a window.
  Sums and means of floats may differ in the last digits, as they do between files.

  Any other query reads the points. With `rollups: false`, all do.

  ## After points have expired

  Points are deleted only when all rollups of their measurement have them. After that a rollup is
  all there is, and this holds for times before the retention of the points:

    * only aggregates with a suitable interval return something. Others see no points there, as if
      there were no rollup;
    * a range starts with the first whole window in it. Points of a window that the range cuts
      through are not there any more;
    * a late point is refused with `:expired`, so a window no longer changes.

  Summaries with a `:retention` of their own are not returned once they have expired. On disk they can stay for
  up to a month longer, because finished days of a month share a table.

  So choose the shortest window for the finest chart that you want of old data.

  A rollup that is added later sums up the points that are there. It starts with the first window
  of which no point has expired.

  ## Counters

  An increase depends on the order of the points, so for `:increase` a rollup is used up to the first point that it does not
  have yet, and the points from there on. While points come in order, those are only the newest ones. After a late
  point, such a query is as slow as without a rollup until the next refresh.

  Rollups that an earlier version wrote do not have increases. Queries for them read the points, and get no
  increase for what has expired. A day gets them when a new point comes to it.
  """
end
