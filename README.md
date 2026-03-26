# Распределённый журнал (Raft)

Задание: реализовать базовый алгоритм Raft по статье [Raft](https://raft.github.io/raft.pdf) на Go с
использованием симулятора [Hive](../../../pkg/hive).

---

## Где писать код

1. **Главная точка входа** — интерфейс [`raft.RaftHandlers`](raft/handlers.go). Заготовка с пустыми методами (кроме
   минимального `Bootstrap`) лежит в [`raft/handlers_impl.go`](raft/handlers_impl.go). Нужно реализовать его методы.

2. **Интеграция с симулятором** — пакет [`node`](node/): [`RaftNode`](node/raft_node.go) при старте вызывает ваш
   `Bootstrap` и дальше на каждое входящее сообщение и срабатывание таймера вызывает соответствующий метод
   `RaftHandlers`. Если в [`NewRaftNode`](node/raft_node.go) передать `handlers == nil`, подставится значение из
   `NewRaftHandlers()` (текущая заглушка). Для своей реализации можно передать свой объект, реализующий `RaftHandlers`,
   последним аргументом.

3. **Не нужно** менять типы RPC, [`Storage`](raft/storage.go), обвязку Hive в `node` — только алгоритм в `RaftHandlers`.

---

## Как устроен поток данных

- Симулятор доставляет сообщения в [`RaftNode.Receive`](node/raft_node.go) и по таймерам вызывает обработчики через
  реализацию [`RaftHost`](raft/host.go) ([`raft_host.go`](node/raft_host.go)).
- На каждый вызов метода `RaftHandlers` передаётся [`RaftHost`](raft/host.go) — через него доступны сеть, хранилище,
  state machine и таймеры.

---

## Интерфейс `RaftHost`

Используйте только методы интерфейса [`RaftHost`](raft/host.go):

| Метод                                  | Назначение                                                                                                                                                                                                                                                                                                           |
|----------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ProcessID()`                          | Числовой id этого процесса (1 … N).                                                                                                                                                                                                                                                                                  |
| `NProcesses()`                         | Число процессов в кластере.                                                                                                                                                                                                                                                                                          |
| `Send(destID int, msg Message)`        | Отправить RPC другому процессу (`destID` — тоже 1 … N). Тип сообщения — указатель на одну из структур из [`raft/types.go`](raft/types.go), реализующих [`Message`](raft/types.go).                                                                                                                                   |
| `StartTimeout(kind TimeoutKind)`       | Запланировать следующий таймер: [`TimeoutElection`](raft/types.go) — ожидание до выборов (фолловер/кандидат); [`TimeoutLeaderHeartbeat`](raft/types.go) — интервал heartbeat на лидере. Повторный вызов отменяет предыдущий таймер этого узла и ставит новый (см. реализацию в [`raft_host.go`](node/raft_host.go)). |
| `Storage() StorageOps`                 | Persistent state и журнал: [`ReadPersistentState`](raft/storage_ops.go), [`WritePersistentState`](raft/storage_ops.go), [`ReadLastLogId`](raft/storage_ops.go), [`ReadLog`](raft/storage_ops.go), [`AppendLogEntry`](raft/storage_ops.go).                                                                           |
| `Machine() StateMachineOps`            | Детерминированная state machine: только [`Apply(Command)`](raft/statemachine_ops.go) для уже закоммиченных команд.                                                                                                                                                                                                   |
| `OnClientCommandResult(CommandResult)` | Вернуть результат клиенту на исходном процессе после того, как команда применена к SM (после commit).                                                                                                                                                                                                                |

**Важно:** в классическом Raft записи в лог и вызовы `Apply` к state machine допускаются только для committed
индексов. Heartbeat с пустым `Entry` не добавляет запись в лог, но может обновлять `commitIndex` у фолловера.

---

## Хранилище, индексы и сообщения

- Индексы журнала с 1; пустой лог описывается [`StartLogId`](raft/types.go) `(0, 0)` как «последняя запись до любых
  данных».
- [`AppendEntryRpc`](raft/types.go): поле `PrevLog` — согласование хвоста лога; `Entry == nil` — heartbeat;
  `LeaderCommit` — подсказка лидера для `commitIndex` на реплике.
- [`AppendEntryResult`](raft/types.go):
    - `LastIndex == nil` — RPC отклонён (несовпадение терма, `PrevLog`, и т.п. по правилам Raft).
    - `LastIndex != nil` — успех; значение `*LastIndex` — индекс последней записи в логе этой реплики после
      успешного применения RPC (в том числе после добавления одной новой записи). Лидер использует ответы для
      продвижения `matchIndex` / `nextIndex`.
- [`RequestVoteRpc`](raft/types.go) / [`RequestVoteResult`](raft/types.go) — стандартные правила голосования и термов.
- Клиент: [`OnClientCommand`](raft/handlers.go) — команда с локального узла; [`ClientCommandRpc`](raft/types.go) / [
  `ClientCommandResult`](raft/types.go) — пересылка на лидера и ответ инициатору. В журнал на одну операцию клиента — 
  одна запись (один RPC с данными).

---

## Методы `RaftHandlers`: когда вызываются и что делать

### `Bootstrap(host RaftHost)`

Вызывается один раз при [`RaftNode.Start`](node/raft_node.go), когда уже настроен `Send`. Инициализируйте внутреннее
состояние процесса (роль фолловера, термы, пустые индексы и т.д.) и запустите первый таймер выборов, например
`host.StartTimeout(TimeoutElection)`.

### `OnLeaderFailure(host RaftHost)`

Не вызывается симулятором напрямую — опциональный хук для вашей логики (метрики, единая точка «потеряли лидера»).
Типично вызывают из `OnElectionTimeout` перед переходом кандидата и началом выборов.

### `OnElectionTimeout(host RaftHost)`

Сработал таймер выборов. Для фолловера/кандидата: считать, что лидер не подтвердил жизнь, увеличить терм при
необходимости, начать/продолжить выборы (RequestVote), голосовать за себя, сбрасывать/назначать `votedFor`, рассылать
запросы. Для лидера этот колбэк обычно игнорируют (если вы случайно оставили election-таймер на лидере — приведите
таймеры в соответствие с ролью).

### `OnLeaderHeartbeatTimeout(host RaftHost)`

Только для лидера: пора отправить heartbeats (пустые AppendEntries) или догнать репликацию. После отправки снова
вызовите `host.StartTimeout(TimeoutLeaderHeartbeat)` с нужной задержкой.

### `OnVoteRequest` / `OnVoteResponse`

Обработка [`RequestVoteRpc`](raft/types.go) и [`RequestVoteResult`](raft/types.go): обновление `currentTerm`,
голосование, подсчёт голосов при кандидатуре, переход в лидера при большинстве.

### `OnLogAppendRequest` / `OnLogAppendResponse`

AppendEntries: на реплике — проверка `PrevLog`, обрезка/добавление записи, обновление `commitIndex`, ответ с
корректным [`AppendEntryResult`](raft/types.go). На лидере — обработка ответа, корректировка `nextIndex`/`matchIndex`,
продвижение `commitIndex` и применение к SM через `Apply` для новых committed индексов.

### `OnClientCommand`

Локальная команда: если процесс — лидер, добавить в лог и запустить репликацию; если нет — узнать/хранить `leaderID` и
переслать (например через [`SendClientCommandToLeader`](raft/replicate.go)) или поставить в очередь до появления
лидера (как договорено в вашей модели).

### `OnClientCommandRPC` / `OnClientCommandResultMsg`

Пересылка команды на лидера и доставка [`ClientCommandResult`](raft/types.go) обратно на процесс-инициатор после commit.

---

## Вспомогательные функции

В [`raft/replicate.go`](raft/replicate.go):

- `SendClientCommandToLeader` — отправить [`ClientCommandRpc`](raft/types.go) лидеру с актуальным термом из
  persistent state.
- `CommitLogEntries` — для диапазона индексов `(lastApplied, newCommitIndex]` прочитать записи из `host.Storage()`,
  применить `host.Machine().Apply` — удобно на фолловере после обновления `commitIndex` и на лидере при продвижении
  commit.

Использовать необязательно: можно встроить ту же логику в свои методы.

---

## Параллелизм

Вызовы `RaftHandlers` могут приходить из разных goroutines (сеть и таймеры). Если храните мутабельное состояние
процесса (роль, термы, индексы, очереди), защитите его, например `sync.Mutex`, на время обработки каждого метода.

---

## Идентификаторы процессов и узлы Hive

- В логике Raft id процессов — целые от 1 до N (как в [`RaftHost.ProcessID`](raft/host.go)).
- В Hive узлы — строки `"1"`, `"2"`, …; преобразование выполняется в [`node`](node/).

---

## Запуск тестов

```bash
go test ./...
```

- [`rafttest`](rafttest/) — изолированные тесты с моком [`MockEnv`](rafttest/mock_env.go): фиксируется
  последовательность действий (`Send`, запись persistent state, таймеры, лог).
- [`node`](node/) — интеграция с полным [`hive.Simulator`](../../pkg/hive). Имеет смысл держать [
  `TimerSchedule.ElectionMin`](node/raft_node.go) заметно больше типичной задержки доставки сообщений в тесте, чтобы
  реже получать ложные выборы до стабилизации лидера.
