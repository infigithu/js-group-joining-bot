# Free database setup (Supabase, no card)
1. supabase.com -> New project (free). Wait until it is ready.
2. SQL Editor -> run:
   create table bot_state (key text primary key, value jsonb not null);
3. Project Settings -> API: copy the Project URL and the `service_role` key.
4. In Render -> Environment add:
   SUPABASE_URL = <Project URL>
   SUPABASE_KEY = <service_role key>
On first start the bot copies groups.json into the table; after that the
database is the source of truth.
