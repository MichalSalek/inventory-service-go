# inventory-service-go

[English](README.md) | **Polski**

> Usługa magazynowa sklepu internetowego, napisana drugi raz, w Go. Zastępuje oryginał w TypeScripcie bez żadnej zmiany w reszcie systemu, a obie wersje mogą działać obok siebie jako jedna usługa.

Przy każdym zamówieniu trzeba sprawdzić, czy wystarczy towaru, także wtedy, gdy pięćdziesiąt osób chce ostatnich dziesięciu sztuk, gdy Kafka dostarczy zamówienie dwa razy albo gdy baza danych właśnie się restartuje. W projekcie [ecommerce-order-platform](https://github.com/MichalSalek/ecommerce-order-platform) robi to usługa w NestJS. Usługa z tego repozytorium robi to samo i używa tych samych zdarzeń, tabel, ścieżek HTTP, nazw metryk i zmiennych środowiskowych.

Czy obie wersje zachowują się tak samo, sprawdza z zewnątrz repozytorium [one-service-many-languages](https://github.com/MichalSalek/one-service-many-languages): jeden zestaw testów, który nie wie, z jakim językiem rozmawia, oraz testy obciążeniowe, które pokazują, ile kosztuje różnica.

To projekt do portfolio, nieużywany na produkcji. Kod napisali agenci kodujący według moich wymagań, a jego działanie sprawdzają testy wymienione niżej.

## Od czego zacząć

| Jeśli chcesz zobaczyć... | Zajrzyj tutaj |
| --- | --- |
| Co zapobiega sprzedaży większej liczby sztuk, niż jest w magazynie | [reservation.go](internal/reservation/reservation.go) i [200 zamówień na 10 sztuk](internal/integration/reservation_test.go) |
| Ponowienia, które wstrzymują jedną partycję i nic więcej | [consumer.go](internal/messaging/consumer.go), [worker.go](internal/messaging/worker.go) i [test z zablokowaną wiadomością i drugą instancją](internal/integration/messaging_test.go) |
| Zdarzenie, które zostaje wysłane wtedy i tylko wtedy, gdy zmiana została zatwierdzona w bazie | [outbox.go](internal/outbox/outbox.go), [relay.go](internal/outbox/relay.go) |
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
    DB --> R[wysyłka zdarzeń]
    R --> K2[[inventory.events.v1]]
```

- **Jedna transakcja na zamówienie.** Identyfikator wiadomości, zmniejszenie stanu magazynu, rezerwacja i odpowiedź są zapisywane razem albo wcale. Powtórzona wiadomość znajduje swój identyfikator i nic nie robi.
- **Jeden warunkowy `UPDATE` na produkt**, z `available >= quantity` w `WHERE`. Przed zapisem nie ma odczytu, więc nie ma chwili, w której dwie osoby widzą tę samą ostatnią sztukę.
- **Jedna gorutyna na partycję.** Zamówienia są obsługiwane równolegle, ale zdarzenia jednego zamówienia nigdy się nie wyprzedzają. Wiadomość, której nie udało się przetworzyć, czeka we własnej gorutynie. Pętla odczytu wstrzymuje tylko tę partycję, której kolejka za bardzo urosła.
- **Awaria bazy i błędna wiadomość są obsługiwane inaczej.** Gdy PostgreSQL jest niedostępny, wiadomości czekają, aż wróci. Wiadomość, której nie da się przetworzyć, trafia na dead-letter topic razem z przyczyną błędu.
- **Zdarzenia są wysyłane zaraz po zatwierdzeniu i w kolejności zapisu** przez jedną instancję, która trzyma advisory lock w PostgreSQL. Numer blokady jest taki sam jak w usłudze w TypeScripcie, więc gdy obie wersje działają obok siebie, zdarzenia nadal wysyła tylko jedna instancja.

## Uruchomienie

Potrzebny jest Docker z Compose, a do testów Go 1.27.

```bash
make up                                          # usługa z własnym PostgreSQL i Kafką
curl http://localhost:3002/stock/brass-lamp      # {"sku":"brass-lamp","available":50}
make check                                       # formatowanie, vet, testy jednostkowe
make test                                        # wszystko, na prawdziwym PostgreSQL i Kafce
```

Aby uruchomić platformę z tą usługą zamiast wersji w TypeScripcie, umieść oba repozytoria w jednym folderze i wykonaj:

```bash
cd ../ecommerce-order-platform
docker compose -f docker-compose.yml -f ../inventory-service-go/compose.platform.yaml up --build --detach --wait
npm run demo
```

Demo platformy składa zamówienia, pokazuje odrzuconą kartę i płatność, której czas minął, a potem próbuje sprzedać 10 sztuk pięćdziesięciu osobom. Ślad każdego przyjętego zamówienia przechodzi w Jaegerze z Node.js do Go i z powrotem.

Na Kubernetesie obraz zastępuje oryginał przez [rolling update](scripts/replace.sh), a [workflow platform](.github/workflows/platform.yml) robi to w obie strony, podczas gdy zamówienia wciąż napływają. Pierwszy przebieg jest [zapisany](https://github.com/MichalSalek/one-service-many-languages/blob/main/results/2026-12-23-cluster.json): 658 zamówień, każde potwierdzone i opłacone dokładnie raz.

## Decyzje

- **Biblioteka standardowa wszędzie, gdzie wystarcza**: `net/http`, `log/slog`, `encoding/json/v2` i `uuid`. Poza nią: `pgx`, `franz-go`, klient Prometheusa i OpenTelemetry.
- **`encoding/json/v2`, a nie `encoding/json`.** Pierwsza wersja nie rozróżnia wielkości liter w nazwach pól, więc przyjęłaby wiadomości, które pozostałe usługi odrzucają.
- **Strategie podziału partycji takie jak w librdkafka** (range, round robin) zamiast domyślnej z franz-go. Do grupy konsumentów mogą należeć tylko instancje ze wspólną strategią, a instancja w TypeScripcie musi móc do niej dołączyć.
- **Bez frameworka i kontenera DI.** Części składa jedna funkcja, która decyduje też o kolejności zatrzymywania.

## Ograniczenia

- `PUT /stock` nie ma uwierzytelniania, tak jak w oryginale.
- Dokument OpenAPI jest pod `/docs-json`, ale nie ma strony Swagger.
- Ślady nie mają osobnych spanów dla zapytań SQL; oryginał dostaje je z Prismy.

## Licencja

MIT
