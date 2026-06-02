sqlite3 db/players.sqlite <<'SQL'
.headers on
.mode column
.width 20 60

.print ===== 0) ФАЙЛ И СИСТЕМА =====
PRAGMA foreign_keys;
PRAGMA journal_mode;
PRAGMA user_version;

.print
.print ===== 1) СПИСОК ТАБЛИЦ =====
.tables

.print
.print ===== 2) ПОЛНАЯ СХЕМА =====
.schema

.print
.print ===== 3) INFO: players =====
PRAGMA table_info(players);
PRAGMA index_list(players);

.print
.print ===== 4) INFO: games =====
PRAGMA table_info(games);
PRAGMA foreign_key_list(games);
PRAGMA index_list(games);

.print
.print ===== 5) СЧЁТЧИКИ =====
SELECT 'players' AS table_name, COUNT(*) AS rows FROM players;
SELECT 'games'   AS table_name, COUNT(*) AS rows FROM games;

.print
.print ===== 6) ПРИМЕР СТРОК =====
.print -- players (3)
SELECT * FROM players LIMIT 3;

.print -- games (3)
SELECT * FROM games LIMIT 3;

.print
.print ===== 7) SQL ИНДЕКСОВ =====
SELECT name, sql FROM sqlite_master WHERE type='index' AND tbl_name='players';
SELECT name, sql FROM sqlite_master WHERE type='index' AND tbl_name='games';
SQL
