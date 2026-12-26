# Threading and Deadlocks

You can use a query, a mutation, or the client from any thread. Fetchling never holds one of its own locks while it calls your code, so a callback can safely use the same query, or wait for a lock of your own. A few patterns can still deadlock, because the code ends up waiting for itself. This page lists what to avoid.

## Where Your Code Runs

| Your code | Runs on |
|---|---|
| Subscribers to `State`, `Success`, `Failure`, `Settled` | The thread that caused the change, often a thread-pool thread. Use `ObserveOnUi()` or `InvokeAsync` to get to the UI thread. |
| `Fetcher`, up to its first `await` | Normally the thread that started the fetch. If another thread is just starting a fetch of the same query, that thread also starts yours, with your `AsyncLocal` values. |
| `GetNextPageParam`, `GetPreviousPageParam` | The thread calling `FetchNextPage` or `FetchPreviousPage`, and the thread on which a page fetch completes. |
| The updater passed to `IQueryClient.SetData` | The calling thread. |
| The selector passed to `Map` | The thread delivering a state, or the thread reading `CurrentState`. It can run more than once for the same data, so return a value and do nothing else. |

Each subscriber gets every state in order and one at a time. While it is busy, new states wait, so `CurrentState` can already be ahead of the state it is handling. If a subscriber changes the query from inside its callback, it receives the new state after that callback returns.

## What to Avoid

### Blocking on a query's result

Don't call `.Result`, `.Wait()` or `.GetAwaiter().GetResult()` on something the query still has to deliver, least of all inside one of its callbacks:

```csharp
query.State.Subscribe(state =>
{
    query.Refetch();
    // Deadlocks if the fetcher completed synchronously, for example because it had the data cached.
    var next = query.State.Skip(1).FirstAsync(s => s.IsSuccess).ToTask().Result;
});
```

Such a fetcher delivers its result while the fetch is still being started, and the refetch only starts once that is done. Your callback then waits for the refetch, and the refetch waits for your callback. With a fetcher that really is asynchronous the same code happens to work, so the problem is easy to miss.

On a UI thread or in a Blazor component, blocking on a fetch can also deadlock without a subscriber, because the continuation may need the thread you are blocking. Use `await`, or react to the state in the subscription.

### Waiting for a query inside its own fetcher

A fetcher that waits for the query it belongs to waits for itself, even with `await`:

```csharp
// Never completes: PrefetchAsync joins the fetch in flight, which is this one.
Fetcher = async (id, ct) =>
{
    await query.PrefetchAsync(id, ct);
    return await api.GetAsync(id, ct);
}
```

The same goes for two queries whose fetchers wait for each other. Call the shared API method from both fetchers instead.

### Blocking for a long time in a callback

A subscriber that blocks holds up its own later states. A fetcher that blocks before its first `await` holds up later fetches of the same query, including a `Refetch()` meant to replace it. Keep subscribers short, and make fetchers asynchronous from the start; wrap unavoidable blocking work in `Task.Run`.

### Two subscribers waiting for each other

Rx operators such as `Switch`, `Merge` and `CombineLatest`, and Fetchling's `State` stream, which uses `Switch`, hold a lock of their own while they call the next step. Fetchling cannot release that one. Two subscribers that run on different threads and each wait for the other to receive something can therefore deadlock. Don't wait for another subscription inside a callback.

### Side effects in updaters and page-param delegates

The `SetData` updater, `GetNextPageParam` and `GetPreviousPageParam` run on a snapshot. If the data changes in the meantime, Fetchling calls them again with the new data, so no write is lost, but they **can run more than once**. Return a new value and do nothing else:

```csharp
// Good: only depends on its input.
client.SetData<Todo[]>(key, todos => [.. todos, newTodo]);

// Avoid: may add the item or send the notification twice.
client.SetData<List<Todo>>(key, todos =>
{
    todos.Add(newTodo);
    notifier.Notify("added");
    return todos;
});
```

If the data keeps changing, Fetchling makes one last attempt while holding the query's lock, so that the call always finishes. For that reason, these delegates should also never wait for another thread.

### Custom schedulers that run work immediately

If you register your own `IScheduler`, it must not run scheduled work synchronously inside `Schedule`, and must not call back into the client from `Now` or `Schedule`. Fetchling calls both while holding locks. `DefaultScheduler` and `TestScheduler` are fine; `ImmediateScheduler` is not.
