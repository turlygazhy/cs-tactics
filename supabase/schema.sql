-- КС Тактики: каталог раскидок. Читают все, меняет только админ, «Не работает» может отметить любой.

create table if not exists public.admins (
  user_id uuid primary key references auth.users on delete cascade,
  created_at timestamptz not null default now()
);
alter table public.admins enable row level security;
drop policy if exists "admin sees self" on public.admins;
create policy "admin sees self" on public.admins for select to authenticated using (user_id = (select auth.uid()));

create or replace function public.is_admin() returns boolean
language sql stable security definer set search_path = public as $$
  select exists (select 1 from public.admins where user_id = auth.uid());
$$;
revoke all on function public.is_admin() from public;
grant execute on function public.is_admin() to anon, authenticated;

create table if not exists public.lineups (
  id uuid primary key default gen_random_uuid(),
  map text not null check (map in ('mirage','dust2','inferno','nuke','ancient','anubis','cache')),
  site text not null default 'A' check (site in ('A','B','Mid','Другое')),
  side text not null default 'T' check (side in ('T','CT')),
  kind text not null check (kind in ('smoke','molly','flash','he')),
  name text not null check (char_length(name) between 1 and 80),
  land_x real not null,
  land_y real not null,
  stand_x real,
  stand_y real,
  throw_type text not null default 'normal' check (throw_type in ('normal','jump','run_jump','walk','right','both')),
  note text check (note is null or char_length(note) <= 500),
  video_url text check (video_url is null or video_url ~ '^https://(www\.|m\.)?(youtube\.com|youtu\.be)/'),
  images text[] not null default '{}',
  published boolean not null default false,
  checked_at date,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists lineups_map_idx on public.lineups (map, kind);
alter table public.lineups enable row level security;
drop policy if exists "read published" on public.lineups;
drop policy if exists "admin insert" on public.lineups;
drop policy if exists "admin update" on public.lineups;
drop policy if exists "admin delete" on public.lineups;
create policy "read published" on public.lineups for select to anon, authenticated using (published or (select public.is_admin()));
create policy "admin insert" on public.lineups for insert to authenticated with check ((select public.is_admin()));
create policy "admin update" on public.lineups for update to authenticated using ((select public.is_admin())) with check ((select public.is_admin()));
create policy "admin delete" on public.lineups for delete to authenticated using ((select public.is_admin()));

create or replace function public.touch_updated_at() returns trigger language plpgsql as $$
begin new.updated_at = now(); return new; end; $$;
drop trigger if exists lineups_touch on public.lineups;
create trigger lineups_touch before update on public.lineups for each row execute function public.touch_updated_at();

create table if not exists public.reports (
  id bigint generated always as identity primary key,
  lineup_id uuid not null references public.lineups on delete cascade,
  client_id text not null check (char_length(client_id) between 8 and 64),
  created_at timestamptz not null default now(),
  unique (lineup_id, client_id)
);
alter table public.reports enable row level security;
drop policy if exists "anyone reports published" on public.reports;
drop policy if exists "admin reads reports" on public.reports;
drop policy if exists "admin clears reports" on public.reports;
create policy "anyone reports published" on public.reports for insert to anon, authenticated
  with check (exists (select 1 from public.lineups l where l.id = lineup_id and l.published));
create policy "admin reads reports" on public.reports for select to authenticated using ((select public.is_admin()));
create policy "admin clears reports" on public.reports for delete to authenticated using ((select public.is_admin()));

grant select on public.lineups to anon, authenticated;
grant insert, update, delete on public.lineups to authenticated;
grant insert on public.reports to anon, authenticated;
grant select, delete on public.reports to authenticated;
grant select on public.admins to authenticated;

-- картинки: читают все по ссылке, загружает и удаляет только админ
insert into storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
values ('lineups', 'lineups', true, 3145728, array['image/jpeg','image/png','image/webp'])
on conflict (id) do update set public = true, file_size_limit = 3145728, allowed_mime_types = array['image/jpeg','image/png','image/webp'];
drop policy if exists "lineups admin insert" on storage.objects;
drop policy if exists "lineups admin update" on storage.objects;
drop policy if exists "lineups admin delete" on storage.objects;
drop policy if exists "lineups admin select" on storage.objects;
create policy "lineups admin insert" on storage.objects for insert to authenticated with check (bucket_id = 'lineups' and (select public.is_admin()));
create policy "lineups admin update" on storage.objects for update to authenticated using (bucket_id = 'lineups' and (select public.is_admin()));
create policy "lineups admin delete" on storage.objects for delete to authenticated using (bucket_id = 'lineups' and (select public.is_admin()));
create policy "lineups admin select" on storage.objects for select to authenticated using (bucket_id = 'lineups' and (select public.is_admin()));

-- стартовые точки как черновики: видны только админу, пока не опубликуешь
insert into public.lineups (map, site, side, kind, name, land_x, land_y)
select * from (values
  ('mirage', 'A', 'T', 'smoke', 'CT', 447, 817),
  ('mirage', 'A', 'T', 'smoke', 'Jungle', 395, 653),
  ('mirage', 'A', 'T', 'smoke', 'Stairs', 481, 721),
  ('mirage', 'A', 'T', 'flash', 'Над A', 555, 771),
  ('mirage', 'B', 'T', 'smoke', 'Window', 385, 431),
  ('mirage', 'B', 'T', 'smoke', 'Connector', 453, 565),
  ('mirage', 'B', 'T', 'smoke', 'Market', 241, 359),
  ('mirage', 'B', 'T', 'flash', 'Над B', 175, 261),
  ('dust2', 'B', 'T', 'smoke', 'B Doors', 263, 215),
  ('dust2', 'B', 'T', 'smoke', 'Window у B', 305, 185),
  ('dust2', 'B', 'T', 'molly', 'Задний угол B', 105, 151),
  ('dust2', 'B', 'T', 'flash', 'Над B', 185, 215),
  ('dust2', 'A', 'T', 'smoke', 'CT у A', 641, 205),
  ('dust2', 'A', 'T', 'smoke', 'Xbox', 475, 395),
  ('dust2', 'A', 'T', 'flash', 'Над A с Long', 815, 195),
  ('dust2', 'A', 'T', 'flash', 'Над A с Short', 691, 263),
  ('inferno', 'B', 'T', 'molly', 'Car', 501, 337),
  ('inferno', 'B', 'T', 'smoke', 'CT у B', 591, 193),
  ('inferno', 'B', 'T', 'smoke', 'Coffins', 431, 111),
  ('inferno', 'B', 'T', 'flash', 'Над B', 471, 251),
  ('inferno', 'A', 'T', 'smoke', 'Library', 925, 641),
  ('inferno', 'A', 'T', 'smoke', 'Arch', 791, 501),
  ('inferno', 'A', 'T', 'molly', 'Pit', 951, 781),
  ('inferno', 'A', 'T', 'flash', 'Над A', 831, 701),
  ('nuke', 'A', 'T', 'smoke', 'Main', 525, 191),
  ('nuke', 'A', 'T', 'smoke', 'Внутри A', 441, 251),
  ('nuke', 'A', 'T', 'flash', 'Над A', 425, 201),
  ('nuke', 'B', 'T', 'smoke', 'B со стороны CT', 905, 151),
  ('nuke', 'B', 'T', 'flash', 'Над B', 871, 205),
  ('ancient', 'A', 'T', 'smoke', 'Проход CT к A', 389, 217),
  ('ancient', 'A', 'T', 'smoke', 'Второй проход CT к A', 311, 186),
  ('ancient', 'A', 'T', 'smoke', 'Mid', 475, 311),
  ('ancient', 'A', 'T', 'flash', 'Над A', 256, 271),
  ('ancient', 'B', 'T', 'smoke', 'Проход CT к B', 711, 314),
  ('ancient', 'B', 'T', 'smoke', 'Второй проход CT к B', 828, 314),
  ('ancient', 'B', 'T', 'flash', 'Над B', 771, 457),
  ('anubis', 'A', 'T', 'smoke', 'Проход CT к A', 641, 241),
  ('anubis', 'A', 'T', 'smoke', 'Второй проход к A', 823, 385),
  ('anubis', 'A', 'T', 'flash', 'Над A', 761, 255),
  ('anubis', 'B', 'T', 'smoke', 'Проход CT к B', 331, 407),
  ('anubis', 'B', 'T', 'smoke', 'Второй проход к B', 275, 321),
  ('anubis', 'B', 'T', 'flash', 'Над B', 311, 483),
  ('cache', 'A', 'T', 'smoke', 'Проход CT к A', 231, 331),
  ('cache', 'A', 'T', 'smoke', 'Верх A', 331, 145),
  ('cache', 'A', 'T', 'flash', 'Над A', 321, 231),
  ('cache', 'B', 'T', 'smoke', 'Проход CT к B', 237, 651),
  ('cache', 'B', 'T', 'smoke', 'Проход к B из Mid', 291, 561),
  ('cache', 'B', 'T', 'flash', 'Над B', 341, 801)
) as v(map, site, side, kind, name, land_x, land_y)
where not exists (select 1 from public.lineups);

select (select count(*) from public.lineups) as lineups, (select count(*) from storage.buckets where id = 'lineups') as bucket;
-- Пульс для бесплатного плана: маленькая запись в базу, чтобы Supabase видел активность и не усыплял проект.
create table if not exists public.heartbeat (
  id int primary key default 1 check (id = 1),
  beat_at timestamptz not null default now()
);
alter table public.heartbeat enable row level security;
insert into public.heartbeat (id) values (1) on conflict (id) do nothing;
create or replace function public.keepalive() returns timestamptz
language sql volatile security definer set search_path = public as $$
  update public.heartbeat set beat_at = now() where id = 1 returning beat_at;
$$;
revoke all on function public.keepalive() from public;
grant execute on function public.keepalive() to anon, authenticated;
select public.keepalive() as beat_at;

-- Подсадки: ещё один тип в каталоге (только место и картинки)
alter table public.lineups drop constraint if exists lineups_kind_check;
alter table public.lineups add constraint lineups_kind_check check (kind in ('smoke','molly','flash','he','boost'));
-- Стратегии: шаги текстом со ссылками на раскидки. Читают все опубликованные, меняет только админ.
create table if not exists public.strategies (
  id uuid primary key default gen_random_uuid(),
  map text not null check (map in ('mirage','dust2','inferno','nuke','ancient','anubis','cache')),
  side text not null default 'T' check (side in ('T','CT')),
  site text not null default 'A' check (site in ('A','B','Mid','Другое')),
  name text not null check (char_length(name) between 1 and 80),
  steps jsonb not null default '[]'::jsonb check (jsonb_typeof(steps) = 'array' and pg_column_size(steps) < 65536),
  published boolean not null default false,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index if not exists strategies_map_idx on public.strategies (map);
alter table public.strategies enable row level security;
drop policy if exists "read published strategies" on public.strategies;
drop policy if exists "admin insert strategies" on public.strategies;
drop policy if exists "admin update strategies" on public.strategies;
drop policy if exists "admin delete strategies" on public.strategies;
create policy "read published strategies" on public.strategies for select to anon, authenticated using (published or (select public.is_admin()));
create policy "admin insert strategies" on public.strategies for insert to authenticated with check ((select public.is_admin()));
create policy "admin update strategies" on public.strategies for update to authenticated using ((select public.is_admin())) with check ((select public.is_admin()));
create policy "admin delete strategies" on public.strategies for delete to authenticated using ((select public.is_admin()));
drop trigger if exists strategies_touch on public.strategies;
create trigger strategies_touch before update on public.strategies for each row execute function public.touch_updated_at();
grant select on public.strategies to anon, authenticated;
grant insert, update, delete on public.strategies to authenticated;
select count(*) as strategies from public.strategies;
