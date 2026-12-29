---
name: workplace
description: Reach Slack and Discord as a member - find, join and read channels, post, DM people, and ask for access.
---

# Workplace

Two commands call any platform API method as you. They print the platform's JSON answer and exit 1 when the platform refuses.

```sh
gajaeway slack <method> '<JSON params>'
gajaeway discord <HTTP method> </path> '<JSON body>'
```

Never open, print, or send the token files. These commands use them for you.

## Slack

```sh
gajaeway slack conversations.list '{"types":"public_channel,private_channel","exclude_archived":true,"limit":200}'
gajaeway slack conversations.join '{"channel":"C0123456789"}'
gajaeway slack conversations.history '{"channel":"C0123456789","oldest":"1767000000.000000","limit":100}'
gajaeway slack conversations.replies '{"channel":"C0123456789","ts":"1767000000.000000"}'
gajaeway slack users.list '{"limit":200}'
gajaeway slack conversations.open '{"users":"U0123456789"}'
gajaeway slack chat.postMessage '{"channel":"C0123456789","thread_ts":"1767000000.000000","text":"..."}'
```

Lists are paged: repeat with `"cursor"` set to `response_metadata.next_cursor` until it is empty. To DM someone, post to the channel id that `conversations.open` returns.

## Discord

```sh
gajaeway discord GET /users/@me/guilds
gajaeway discord GET /guilds/<guild id>/channels
gajaeway discord GET '/channels/<channel id>/messages?limit=100&after=<message id>'
gajaeway discord POST /users/@me/channels '{"recipient_id":"<user id>"}'
gajaeway discord POST /channels/<channel id>/messages '{"content":"...","message_reference":{"message_id":"<message id>"}}'
```

There is nothing to join: you see every channel of a server you were invited to.

## Replying in the current conversation

Answer normally; the gateway delivers your reply. Use these commands only to speak somewhere else, or you will post twice.

## When you are refused

- Slack `not_in_channel`: join it. A private channel needs an invitation, so ask someone who is in it.
- Slack `missing_scope`: the answer names the scope in `needed`. Ask your manager to add it at https://api.slack.com/apps and reinstall the app.
- Discord `Missing Access` or `Missing Permissions`: ask a server administrator to give your role that permission.
- Anything outside chat, such as a repository, document, or account: ask the person who owns it.

Ask by DM, in your own words: what you need, what for, and what they have to click. Then get on with something else and check back later.
