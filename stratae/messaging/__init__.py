"""
Messaging: indirection by event.

An event names what happened or what is needed, and whatever is attached to it runs as its
pattern says. {py:mod}`stratae.messaging.event` holds the patterns: {py:class}`PubSub
<stratae.messaging.event.PubSub>`, where every attached function runs, and {py:class}`Request
<stratae.messaging.event.Request>`, where one responder answers. Each meets {py:class}`Pattern
<stratae.messaging.event.Pattern>`. The errors raised here derive from {py:exc}`MessagingError
<stratae.messaging.errors.MessagingError>`.
"""
