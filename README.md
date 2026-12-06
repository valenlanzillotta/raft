# Raft

Implementación en Go del algoritmo de consenso [Raft](https://raft.github.io/raft.pdf), hecha como trabajo práctico de **Sistemas Distribuidos I** (FIUBA, 1.º cuatrimestre de 2026).

El TP sigue la estructura del lab de Raft del curso 6.824 (Distributed Systems) del MIT. Incluye:

- **Elección de líder** (2A): timeouts aleatorios, `RequestVote`, heartbeats.
- **Replicación del log** (2B): `AppendEntries` con backtracking rápido ante inconsistencias y avance del `commitIndex` por mayoría.
- **Persistencia** (2C): el estado (`currentTerm`, `votedFor`, log) se guarda y se recupera después de una caída.
- **Snapshots** (2D): compactación del log e `InstallSnapshot` para los seguidores atrasados.

## Estructura

```
src/
├── raft/
│   ├── raft.go        # implementación de Raft (mi código)
│   ├── persister.go   # almacenamiento simulado (código base)
│   ├── config.go      # infraestructura del tester (código base)
│   ├── test_test.go   # tests del lab (código base)
│   └── util.go        # helpers de debug (código base)
├── labrpc/            # RPC simulado sobre una red que pierde, demora y reordena mensajes (código base)
└── labgob/            # wrapper de encoding/gob (código base)
```

## Cómo correrlo

Raft se usa como librería y no tiene ejecutable propio. Se prueba con la suite de tests, que levanta varios peers sobre una red simulada y les inyecta fallas (particiones, caídas, mensajes perdidos).

Requiere Go 1.24 o superior.

```bash
cd src/raft

# todos los tests
go test

# una parte en particular
go test -run 2A
go test -run 2B
go test -run 2C
go test -run 2D

# con el detector de data races
go test -race
```

## Tecnologías

- Go (goroutines, `sync.Mutex`, canales)
- `encoding/gob` para serializar el estado persistido

## Créditos

- El código base (`labrpc`, `labgob`, `persister.go`, `config.go`, `util.go`) y los tests (`test_test.go`) vienen del lab de Raft del curso [6.824 del MIT](https://pdos.csail.mit.edu/6.824/) y los distribuyó la cátedra de Sistemas Distribuidos I de FIUBA.
- La implementación de Raft (`src/raft/raft.go`) es mía.
