# inventory-service-go

[English](README.md) | **Polski**

> Usługa magazynowa sklepu internetowego, napisana drugi raz, w Go. Zastępuje oryginał w TypeScripcie bez żadnej zmiany w reszcie systemu, a obie wersje mogą działać obok siebie jako jedna usługa.

Gdy ktoś składa zamówienie, coś musi zdecydować, czy starczy towaru. Także wtedy, gdy pięćdziesiąt osób chce ostatnich dziesięciu sztuk, gdy Kafka dostarczy zamówienie dwa razy albo gdy baza danych właśnie się restartuje. W projekcie [ecommerce-order-platform](https://github.com/MichalSalek/ecommerce-order-platform) robi to usługa w NestJS. To repozytorium wykonuje tę samą pracę: z tymi samymi zdarzeniami, tabelami, adresami HTTP, nazwami metryk i zmiennymi środowiskowymi.

Jak daleko sięga to "tak samo", sprawdza z zewnątrz repozytorium [one-service-many-languages](https://github.com/MichalSalek/one-service-many-languages): jeden zestaw testów, który nie wie, z jakim językiem rozmawia, oraz testy obciążeniowe, które pokazują, ile kosztuje różnica.

To projekt do portfolio i nie działa na produkcji. Kod napisali agenci kodujący według moich wymagań, a testy opisane niżej mówią, na czym można polegać.

## Od czego zacząć

| Jeśli chcesz zobaczyć... | Zajrzyj tutaj |
| --- | --- |
| Jak usługa nie sprzedaje więcej, niż ma | [reservation.go](internal/reservation/reservation.go) i [200 zamówień na 10 sztuk](internal/integration/reservation_test.go) |
| Ponowienia, które wstrzymują jedną partycję i nic więcej | [consumer.go](internal/messaging/consumer.go), [worker.go](internal/messaging/worker.go) i [test z zablokowaną wiadomością i drugą instancją](internal/integration/messaging_test.go) |
| Zdarzenie, które wychodzi tylko razem z zapisaną zmianą | [outbox.go](internal/outbox/outbox.go), [relay.go](internal/outbox/relay.go) |
| Jak dokładnie usługa sprawdza wiadomości | [parse.go](internal/contract/parse.go) i [co przyjmuje, a co odrzuca](internal/contract/parse_test.go) |
| Uruchamianie i zatrzymywanie we właściwej kolejności | [service.go](internal/service/service.go) |

## Jak to działa

```mermaid
flowchart LR
    K1[[orders.events.v1<br/>6 partycji]] --> P[pętla odczytu]
    P --> W1[wątek partycji 0]
    P --> W2[wątek partycji 1]
    P --> W3[wątek ...]
    W1 & W2 & W3 -->|jedna transakcja:<br/>inbox, stan, rezerwacja, outbox| DB[(PostgreSQL)]
    DB --> R[wysyłka zdarzeń]
    R --> K2[[inventory.events.v1]]
```

- **Jedna transakcja na zamówienie.** Identyfikator wiadomości, mniejszy stan magazynu, rezerwacja i odpowiedź zapisują się razem albo wcale. Powtórzona wiadomość znajduje swój identyfikator i nic nie robi.
- **Jeden warunkowy `UPDATE` na produkt**, z `available >= quantity` w `WHERE`. Przed zapisem nie ma odczytu, więc nie ma chwili, w której dwie osoby widzą tę samą ostatnią sztukę.
- **Jedna gorutyna na partycję.** Zamówienia są obsługiwane równolegle, ale zdarzenia jednego zamówienia nigdy się nie wyprzedzają. Wiadomość, która się nie udała, czeka we własnej gorutynie. Pętla odczytu wstrzymuje tylko tę partycję, której kolejka za bardzo urosła.
- **Awaria to nie zła wiadomość.** Gdy PostgreSQL jest niedostępny, wiadomości czekają tak długo, jak trzeba. Wiadomość, która nie może się udać, trafia do osobnego tematu razem z powodem.
- **Zdarzenia wychodzą w kolejności zapisu**, pod blokadą w PostgreSQL, którą trzyma jedna instancja. Numer blokady jest taki sam jak w usłudze w TypeScripcie, więc także w mieszanej parze wysyła tylko jedna.

## Uruchomienie

Potrzebny jest Docker z Compose, a do testów Go 1.27.

```bash
make up                                          # usługa z własnym PostgreSQL i Kafką
curl http://localhost:3002/stock/brass-lamp      # {"sku":"brass-lamp","available":50}
make check                                       # formatowanie, vet, testy jednostkowe
make test                                        # wszystko, na prawdziwym PostgreSQL i Kafce
```

Zamiast usługi w TypeScripcie, gdy oba repozytoria są w jednym folderze:

```bash
cd ../ecommerce-order-platform
docker compose -f docker-compose.yml -f ../inventory-service-go/compose.platform.yaml up --build --detach --wait
npm run demo
```

Demo platformy składa wtedy zamówienia, odrzuca kartę, przekracza czas płatności i sprzedaje 10 sztuk pięćdziesięciu osobom, a każdy ślad w Jaegerze przechodzi z Node.js do Go i z powrotem.

## Decyzje

- **Biblioteka standardowa wszędzie, gdzie wystarcza**: `net/http`, `log/slog`, `encoding/json/v2` i `uuid`. Poza nią: `pgx`, `franz-go`, klient Prometheusa i OpenTelemetry.
- **`encoding/json/v2`, a nie `encoding/json`.** Pierwsza wersja nie rozróżnia wielkości liter w nazwach pól, więc przyjęłaby wiadomości, które pozostałe usługi odrzucają.
- **Podział partycji taki jak w librdkafka** zamiast domyślnego w tym kliencie. Grupa przyjmuje tylko instancje, które mają wspólny sposób podziału, a instancja w TypeScripcie musi móc dołączyć.
- **Bez frameworka i kontenera zależności.** Części składa jedna funkcja, która decyduje też o kolejności zatrzymywania.

## Ograniczenia

- `PUT /stock` nie ma uwierzytelniania, tak jak w oryginale.
- Dokument OpenAPI jest pod `/docs-json`, ale nie ma strony Swagger.
- Ślady nie mają osobnych wpisów dla zapytań SQL; oryginał dostaje je z Prismy.
- Na Kubernetesie wykresy Helm platformy wymagałyby zmiany polecenia sprawdzającego stan usługi.

## Licencja

MIT
