# inventory-service-go

[English](README.md) | **Polski**

> Usługa magazynowa sklepu internetowego, napisana drugi raz, w Go. Zastępuje oryginał w TypeScripcie bez żadnej zmiany w reszcie systemu, a obie wersje mogą działać jednocześnie i dzielić się pracą.

Przy każdym zamówieniu trzeba sprawdzić, czy wystarczy towaru, także wtedy, gdy pięćdziesiąt osób chce ostatnich dziesięciu sztuk, gdy Kafka dostarczy zamówienie dwa razy albo gdy baza danych właśnie się restartuje. W projekcie [ecommerce-order-platform](https://github.com/MichalSalek/ecommerce-order-platform/blob/main/README.pl.md) robi to usługa w NestJS. Usługa z tego repozytorium robi to samo i używa tych samych zdarzeń, tabel, ścieżek HTTP, nazw metryk i zmiennych środowiskowych.

**Co wyszło** z porównania z oryginałem, opisanego w [one-service-many-languages](https://github.com/MichalSalek/one-service-many-languages/blob/main/README.pl.md):

- Obie wersje przechodzą jeden zestaw testów, który nie wie, w jakim języku jest usługa.
- Wersja w Go obsługuje prawie cztery razy więcej zamówień na sekundę, zużywa jedną trzecią czasu procesora na zamówienie i jedną piątą pamięci.
- Na Kubernetesie zastąpiła oryginał i oddała mu miejsce, podczas gdy klienci złożyli 658 zamówień. Każde zostało potwierdzone i opłacone dokładnie raz ([surowy wynik](https://github.com/MichalSalek/one-service-many-languages/blob/main/results/2026-12-23-cluster.json)).

To projekt do portfolio, nieużywany na produkcji. Kod napisali agenci kodujący według moich wymagań, a jego działanie sprawdzają testy wymienione niżej.

## Od czego zacząć

| Jeśli chcesz zobaczyć... | Zajrzyj tutaj |
| --- | --- |
| Co zapobiega sprzedaży większej liczby sztuk, niż jest w magazynie | [reservation.go](internal/reservation/reservation.go) i [200 zamówień na 10 sztuk](internal/integration/reservation_test.go) |
| Ponowienia, które wstrzymują jedną partycję i nic więcej | [consumer.go](internal/messaging/consumer.go), [worker.go](internal/messaging/worker.go) i [test z zablokowaną wiadomością i drugą instancją](internal/integration/messaging_test.go) |
| Zdarzenie, które wychodzi tylko wtedy, gdy zmiana została zatwierdzona | [outbox.go](internal/outbox/outbox.go), [relay.go](internal/outbox/relay.go) |
| Jak dokładnie usługa sprawdza wiadomości | [parse.go](internal/contract/parse.go) i [co przyjmuje, a co odrzuca](internal/contract/parse_test.go) |
| Uruchamianie i zatrzymywanie we właściwej kolejności | [service.go](internal/service/service.go) |

## Jak to działa

```mermaid
flowchart LR
    K1[[orders.events.v1<br/>6 partycji]] --> P[pętla odczytu]
    P --> W1[worker partycji 0]
    P --> W2[worker partycji 1]
    P --> W3[worker ...]
    W1 & W2 & W3 -->|jedna transakcja:<br/>inbox, stan, rezerwacja, outbox| DB[(PostgreSQL)]
    DB --> R[relay]
    R --> K2[[inventory.events.v1]]
```

- **Jedna transakcja na zamówienie.** Identyfikator wiadomości (inbox), zmniejszenie stanu magazynu, rezerwacja i odpowiedź czekająca na wysłanie (outbox) są zapisywane razem albo wcale. Powtórzona wiadomość znajduje swój identyfikator i nic nie robi.
- **Jeden warunkowy `UPDATE` na produkt**, z `available >= quantity` w `WHERE`. Przed zapisem nie ma odczytu, więc nie ma chwili, w której dwie osoby widzą tę samą ostatnią sztukę.
- **Jedna gorutyna na partycję.** Kluczem wiadomości jest identyfikator zamówienia, więc zdarzenia jednego zamówienia trafiają na jedną partycję i są obsługiwane po kolei. Wiadomość, której nie udało się przetworzyć, czeka w gorutynie swojej partycji, a pozostałe partycje działają dalej. Gdy kolejka partycji za bardzo urośnie, pętla odczytu przestaje dla niej pobierać.
- **Awaria bazy i błędna wiadomość są obsługiwane inaczej.** Gdy PostgreSQL jest niedostępny, wiadomości czekają, aż wróci. Wiadomość, której nie da się przetworzyć, trafia na dead-letter topic razem z przyczyną błędu.
- **Relay wysyła zapisane zdarzenia** zaraz po zatwierdzeniu transakcji i w kolejności zapisu. Robi to tylko instancja, która trzyma advisory lock w PostgreSQL. Numer blokady jest taki sam jak w usłudze w TypeScripcie, więc gdy działają obie wersje, zdarzenia nadal wysyła jedna instancja. Po awarii zdarzenie może wyjść dwa razy, a kopię odrzuci inbox odbiorcy.

## Uruchomienie

Potrzebny jest Docker z Compose, do testów także Go 1.27, a do demo platformy Node.js 24.

```bash
make up                                          # usługa z własnym PostgreSQL i Kafką
curl http://localhost:3002/stock/brass-lamp      # {"sku":"brass-lamp","available":50}
make check                                       # formatowanie, vet, testy jednostkowe
make test                                        # wszystko, na prawdziwym PostgreSQL i Kafce
```

Aby uruchomić całą platformę z tą usługą zamiast wersji w TypeScripcie, umieść oba repozytoria w jednym folderze. Najpierw zatrzymaj samą usługę, bo obie używają portu 3002:

```bash
docker compose down
cd ../ecommerce-order-platform
docker compose -f docker-compose.yml -f ../inventory-service-go/compose.platform.yaml up --build --detach --wait
npm run demo
```

Demo platformy składa zamówienia, pokazuje odrzuconą kartę i płatność, której czas minął, a potem próbuje sprzedać 10 sztuk pięćdziesięciu osobom. Trace każdego przyjętego zamówienia przechodzi w Jaegerze z Node.js do Go i z powrotem.

Na Kubernetesie wystarczy [rolling update](scripts/replace.sh). [Workflow w CI](.github/workflows/platform.yml) podmienia usługę w obie strony, podczas gdy zamówienia wciąż napływają.

## Układ katalogów

| Katalog | Co jest w środku |
| --- | --- |
| `cmd/inventory` | program i jego polecenia `migrate` i `healthcheck` |
| `internal/contract` | wiadomości i zasady ich przyjmowania |
| `internal/messaging` | Kafka: konsument, ponowienia, producent |
| `internal/reservation` | decyzja o towarze |
| `internal/outbox` | inbox, outbox i relay |
| `internal/postgres` | połączenie, transakcje, migracje |
| `internal/httpapi`, `internal/telemetry` | ścieżki HTTP; metryki i trace'y |
| `internal/integration` | testy na prawdziwym PostgreSQL i Kafce |

## Decyzje

- **Biblioteka standardowa wszędzie, gdzie wystarcza**: `net/http`, `log/slog`, `encoding/json/v2` i `uuid`. Poza nią: `pgx`, `franz-go`, klient Prometheusa i OpenTelemetry.
- **`encoding/json/v2`, a nie `encoding/json`.** Pierwsza wersja nie rozróżnia wielkości liter w nazwach pól, więc przyjęłaby wiadomości, które pozostałe usługi odrzucają.
- **Strategie podziału partycji jak w librdkafka** (range, round robin), czyli bibliotece, na której działa usługa w TypeScripcie, zamiast domyślnej z franz-go. Kafka pozwala instancji dołączyć do grupy tylko wtedy, gdy mają wspólną strategię.
- **Bez frameworka i kontenera DI.** Części składa jedna funkcja, która decyduje też o kolejności zatrzymywania.

## Ograniczenia

- `PUT /stock` nie ma uwierzytelniania, tak jak w oryginale.
- Dokument OpenAPI jest pod `/docs-json`, ale nie ma strony Swagger.
- Trace'y nie mają osobnych spanów dla zapytań SQL; oryginał dostaje je z Prismy.

## Licencja

MIT
