# Coaching Group Joining Bot

Students open the bot → see all coaching groups → tap one → get a personal,
one-time join link. A student can be in at most 2 groups (`MAX_GROUPS`).

## Setup
1. Create a bot with @BotFather, put the token in `.env` as `BOT_TOKEN`.
2. Add the bot to **every** group as **admin** with:
   - *Invite users via link* (required)
   - *Ban users* (so it can remove people who sneak in over the limit)
3. Groups register automatically: when an admin listed in `EXEMPT_USER_IDS`
   makes the bot admin in a group, it is saved to `groups.json` and the group
   ID is shown in the bot's Admin Panel. (You can also add `chat_id` entries to
   `groups.json` by hand; `name` can be left empty.)
4. Run:
   ```
   .venv/bin/pip install -r requirements.txt   # first time only
   .venv/bin/python bot.py
   ```
   Startup prints ✓/✗ for every group so you can see if permissions are right.

## How the limit is enforced
1. On tap: bot counts the student's current groups; at the limit → no link.
2. The link is a *join-request* link tied to that student's Telegram ID.
   On use, the bot re-checks the limit and auto-approves/declines.
   Forwarded links are declined. Links expire after `LINK_VALID_MINUTES`.
3. Backstop: anyone who joins by another route and is over the limit is removed.

Teachers/staff: group admins are never limited; add other IDs to `EXEMPT_USER_IDS`.
