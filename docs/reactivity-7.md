# Reactive selections in DBLayer 7

This guide describes the 7.0 design. A selection describes the values a screen needs. Rust follows changes to those values. Swift and Kotlin subscribe, display the result and release the subscription.

## How Rust tracks changes

DBLayer 7 uses its own dependency graph in Rust. The model generator identifies fields that affect each selection. Rust adds the specific keys a screen currently follows. Two screens can share a calculation while each keeps its own subscription.

For example, changing a preview author's name updates the affected cards. If the list sorts by message time, the name change leaves the order untouched. If the list sorts by author name, Rust also updates the affected positions. Neither screen needs to compare lists or run a second query.

## Checking the cost of an edit

In the 7.0 design, read diagnostics distinguish keys visited, rows loaded and items delivered. A screen can receive one changed item even when the database reads every key. To check a point edit, observe the initial list, change one visible title and match the update to its committed revision. Compare the work with a larger list using the same sort order. Choose a sort field other than the title for this comparison.

## An inbox with 70 conversations

Subscribe to conversation keys ordered by message time. For each visible card, select the title, preview, preview author and activity. Select the unread total separately for the badge. The total covers the declared set, including conversations outside the visible page.

| Change | What the screen receives |
| --- | --- |
| An author changes their display name | Updated previews for that author. List order stays the same. |
| A message becomes the latest preview | One card value containing the new message and its author. A missing author appears absent. |
| The previous author changes later | No change to this card unless another selected field still references that author. |
| A conversation moves into the visible range | Updated order with the entering conversation and the displaced key removed from the range. |
| A typing signal expires | Activity disappears without an application timer. |
| An upload advances | Only selections requesting progress receive the change. |

A search result can supply a specific preview message. Without that argument the card follows the latest message. The selection follows the chosen message even when the list of conversation keys stays unchanged.

Put fields that must agree in the same selection. Separate subscriptions can reach the UI at different times. Keep view concerns such as swipe position, focus and animations in the app.

## Optimistic changes

Suppose a person pins a conversation offline, then changes its mute setting. The list reflects the pin once Rust commits the intent locally. If the server rejects the pin, Rust restores the correct position using the latest confirmed data. The mute change remains. The screen never saves an old copy for rollback.

An accepted send can replace a temporary message ID with a server ID. The same item stays selected. Observing the receipt distinguishes a pending send from a confirmed one even when the message body stays identical.

## Subscription lifetime

Use Swift Observation or Kotlin StateFlow for current state. A stalled screen can skip intermediate states and receive a complete current value. Use the ordered event stream for individual occurrences. If the event history overflows, the reader receives the missing interval.

Two screens can share a calculation. Leaving one screen releases its interest without cancelling the other. A retained value does not keep a subscription alive. Ending an account invalidates its readers, including queued updates. Device observations remain available.

Choose [read demand](design-7.md) separately. A local observation receives committed changes without requesting the network. Keeping 70 keys in memory does not start 70 requests.
