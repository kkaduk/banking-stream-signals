# Od transakcji do profilu rachunku i karty

Banking Stream Signals • Przewodnik biznesowy po 14 mechanizmach analizy transakcji

Opis dotyczy ustawień domyślnych aplikacji, z osobnym wskazaniem różnic w demonstracji. Przykłady liczbowe pokazują działanie reguł. Scenariusze wydajnościowe służą do planowania testów.

**Spis treści**

- [Co zobaczy analityk?](#co-zobaczy-analityk)
- [Jak odczytać sygnał i jego czas?](#jak-odczytać-sygnał-i-jego-czas)
- [Kiedy dołącza kontekst grafowy?](#kiedy-dołącza-kontekst-grafowy)
- [01. Jak szybko rośnie grupa rachunków?](#01-jak-szybko-rośnie-grupa-rachunków)
- [02. Jak silne jest powiązanie ze zdarzeniem?](#02-jak-silne-jest-powiązanie-ze-zdarzeniem)
- [03. Ile operacji i ilu kontrahentów?](#03-ile-operacji-i-ilu-kontrahentów)
- [04. Jak korekta trafia do grafu?](#04-jak-korekta-trafia-do-grafu)
- [05. Czy odbiorca jest nowy dla nadawcy?](#05-czy-odbiorca-jest-nowy-dla-nadawcy)
- [06. Szybki przepływ i powrót pieniędzy](#06-szybki-przepływ-i-powrót-pieniędzy)
- [07. Ilu odbiorców widać o krok lub dwa dalej?](#07-ilu-odbiorców-widać-o-krok-lub-dwa-dalej)
- [08. Które podmioty tworzą lokalną grupę?](#08-które-podmioty-tworzą-lokalną-grupę)
- [09. Które powiązania sprawdzić najpierw?](#09-które-powiązania-sprawdzić-najpierw)
- [10. Co wydarzyło się po odmowie?](#10-co-wydarzyło-się-po-odmowie)
- [11. Jak rozróżnić rachunek, klienta i kartę?](#11-jak-rozróżnić-rachunek-klienta-i-kartę)
- [12. Jak znaleźć podobny układ relacji?](#12-jak-znaleźć-podobny-układ-relacji)
- [13. Jak daleko od wzorca znajduje się cel?](#13-jak-daleko-od-wzorca-znajduje-się-cel)
- [14. Jak powstaje aktualny profil?](#14-jak-powstaje-aktualny-profil)
- [Od profilu do decyzji analityka](#od-profilu-do-decyzji-analityka)
- [Jedna karta, trzy rachunki, ilu klientów?](#jedna-karta-trzy-rachunki-ilu-klientów)
- [Które operacje uwzględnia monitoring?](#które-operacje-uwzględnia-monitoring)
- [Co umożliwia pracę przy dużym ruchu?](#co-umożliwia-pracę-przy-dużym-ruchu)
- [Scenariusz 200 000 transakcji na sekundę](#scenariusz-200-000-transakcji-na-sekundę)
- [Ile analiz grafowych trzeba obsłużyć?](#ile-analiz-grafowych-trzeba-obsłużyć)
- [Jak potwierdzić skalę i jakość wyników?](#jak-potwierdzić-skalę-i-jakość-wyników)
- [Jak sprawdzić wyniki na demonstracji?](#jak-sprawdzić-wyniki-na-demonstracji)

## Co zobaczy analityk?

**Trzy wpłaty i szybki przelew dalej.** Czy rachunek pośredniczy w przepływie środków? Ile rachunków wysłało pieniądze? Gdzie trafiły pieniądze? System pozwala rozdzielić te pytania. Liczy rachunki, wskazuje konkretne pary płatności i pokazuje dalsze powiązania. Ustalenie tożsamości osób wymaga danych banku.

### Przykład od pierwszej wpłaty do wyniku

Załóżmy, że wszystkie operacje są zaksięgowane w PLN, docierają na czas, a rachunki wcześniej nie miały innych operacji. Czas podano w UTC. K7 to token karty przypisany w danych tylko do ostatniego przelewu.

| Czas i dowód | Operacja | Co można już ustalić |
| --- | --- | --- |
| 10:00:20 • T1 | A → B, 1 000 zł | A ma nowego odbiorcę B. |
| 10:01:00 • T2 | D → B, 100 zł | B ma dwóch różnych płatników. |
| 10:01:30 • T3 | E → B, 50 zł | B spełnia próg trzech płatników. Licznik czeka na koniec okna. |
| 10:02:20 • T4 | B → C, 900 zł, K7 | T1 i T4 tworzą `RAPID_RELAY` na B. Upłynęło 120 s, a stosunek kwot wynosi 0,90. |
| Koniec okna | 10:05:00 | Dla wpływów B powstają `FAN_IN`, `VELOCITY` i `NEIGHBORHOOD_SKETCH`. Suma wynosi 1 150 zł. |

### Jak wykorzystać tę informację

**Najpierw otwórz T1 i T4.** Kwoty T2 i T3 są zbyt małe, by każda z osobna pasowała do T4. Wszystkie trzy wpłaty tworzą jednak obraz koncentracji. Sygnały dotyczą częściowo tych samych zdarzeń, więc nie należy traktować ich jako niezależnych potwierdzeń.

**Następnie sprawdź B i C.** Jeśli B regularnie rozlicza sprzedaż wielu sprzedawców, podobny układ może być oczekiwany. Porównaj odbiorcę C z umową i historią rozliczeń. Jedno użycie K7 tworzy powiązanie z B, ale nie wystarcza do wykazania współdzielenia karty.

> System dostarcza materiał do weryfikacji. Nie ustala pochodzenia konkretnych złotówek, nie wydaje decyzji o nadużyciu i nie blokuje transakcji. Priorytet sprawy i dalsze działania określa proces banku.

## Jak odczytać sygnał i jego czas?

**Sygnał to zapis konkretnej obserwacji.** W strumieniu Kafka `signals.online.v1` pojawiają się wyniki Flinka, a w `signals.graph.v1` późniejsze wyniki analizy grafu. Ten sam rachunek może wystąpić w wielu sygnałach. Poniżej pokazano pola przykładowego wyniku dla B w czytelnej postaci.

| Pole | Wartość i znaczenie |
| --- | --- |
| `algorithm`, `subjectId` | `RAPID_RELAY`, `ACCOUNT:B`. B jest pośrednikiem. |
| `signalId`, `revision`, `active` | Identyfikator wyliczony z reguły, podmiotu i pary dowodów. Pierwsza wersja ma numer 1 i jest aktywna. |
| `transactionId`, `evidence` | T4 domyka wzorzec. Lista [T1, T4] prowadzi do obu płatności. Dla agregatu identyfikator pojedynczej transakcji może być pusty. |
| `features` | `duration_ms` = 120 000 i `amount_similarity` = 0,90. Wartości zależą od reguły. |
| `eventTime`, `scope` | 10:02:20, w danych milisekundy od epoki Unix. Zakres pusty. Dla licznika wpływów ten sam rachunek miałby zakres `INCOMING:PLN`. |
| `truncated` | W przykładzie `false`. Wartość `true` ostrzega np. o ograniczeniu historii, próbki lub listy dowodów. |

### Dlaczego sygnały docierają w różnym czasie

1. **Czas operacji** porządkuje zdarzenia. Flink śledzi postęp czasu na podstawie napływających rekordów. Ten znacznik, zwany watermarkiem, uwzględnia domyślnie 2 s tolerancji na zmianę kolejności. Po 15 s bezczynności partycja może przestać wstrzymywać postęp.
2. **Czas wykrycia** zależy od reguły. Parę przelewów można połączyć po otrzymaniu obu. Liczniki czekają, aż znacznik osiągnie koniec okna. Przerwa w dopływie danych może opóźnić zamknięcie.
3. **Czas dostępności** zależy od zatwierdzenia zapisu. Flink domyślnie rozpoczyna punkty kontrolne co sekundę. Odbiorcy `read_committed` widzą zatwierdzone wyniki. Zapis do Oracle i publikacja profilu mają własne opóźnienia.

> Przy ponownej dostawie zachowaj najwyższą rewizję danego `signalId`. Wyższa wersja z `active=false` wycofuje tę obserwację. Numer wersji płatności i numer wersji sygnału mają osobne znaczenie.

Kod · [Signal.java](../signal-contracts/src/main/java/io/bankstream/contracts/Signal.java) [SignalOutput.java](../signal-flink/src/main/java/io/bankstream/flink/SignalOutput.java) [SignalPipeline.java](../signal-flink/src/main/java/io/bankstream/flink/SignalPipeline.java) [FlinkOptions.java](../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java)

## Kiedy dołącza kontekst grafowy?

**Dodatkowe pytania o sieć powiązań system zadaje dla wybranych obserwacji.** Po włączeniu modułu `GRAPH_WORKER_ENABLED` domyślnie uruchamiają go `FAN_IN` i `RAPID_RELAY`. Każda taka obserwacja jest osobnym punktem startowym. W standardowej konfiguracji usługi moduł jest wyłączony, w demonstracji działa.

### Co trafia do analizy

1. Oracle zapisuje sygnał. Moduł domyślnie odczekuje co najmniej 10 s od aktualizacji rekordu, aby dać czas na zapis relacji. Między zakończeniem cyklu a następnym uruchomieniem mijają 2 s. Następnie zapisuje graniczne pozycje strumienia relacji. Czeka, aż Oracle osiągnie je na każdej partycji i znikną otwarte błędy zapisu relacji. Późniejsze korekty mogą zmienić obraz grafu.
2. Dla aktywnego sygnału moduł pobiera aktualnie aktywne relacje z ostatnich 24 h do czasu sygnału włącznie. Przelew można śledzić od nadawcy do odbiorcy. Powiązanie np. z kartą można przejść w obie strony.
3. Moduł przegląda kolejne poziomy sieci. Domyślnie sprawdza do 2 kroków, 128 węzłów łącznie ze startowym i 32 najnowsze obserwacje na rozwijany węzeł. Powtórzone płatności do tego samego odbiorcy zużywają kilka miejsc.
4. Jeśli oprócz punktu startowego znaleziono przynajmniej jeden węzeł, powstaje pięć podsumowań. Trzy metody mogą dodatkowo wskazać po osiem podmiotów. Łącznie to do 29 aktywnych wyników wbudowanych na jedno uruchomienie, przed ewentualnymi wycofaniami.

### Jak czytać wynik na koncie innego podmiotu

Dla B z przykładu przelew T4 prowadzi do C, a relacja z kartą do K7. Wpłaty T1, T2 i T3 są dowodami koncentracji. Sam kierunek tych przelewów nie pozwala przejść z B wstecz do A, D i E. Dwa sygnały startowe dla B mają różne momenty odcięcia, 10:02:20 i 10:05:00.

Wynik dla C ma własne `subjectId` i `signalId`, lecz przejmuje czas, zakres, rewizję i pole transakcji ze źródłowego sygnału. Moduł łączy dowody grafowe z dowodami źródłowymi, usuwa powtórzenia i zachowuje do 24 pozycji. Ograniczenia próbki lub sygnału startowego przenoszą się na `truncated`.

> Brak wyniku może oznaczać wyłączony moduł, kolejkę, brak dostępnych relacji lub brak kwalifikującego sygnału. Nawet przy `truncated=false` obowiązują granice czasu, głębokości i liczby publikowanych wyników.

Kod · [GraphWorker.java](../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) [GraphSample.java](../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java) [OracleSignalStore.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) [OracleGraphAnalytics.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) [application.properties](../signal-service/src/main/resources/application.properties)

## 01. Jak szybko rośnie grupa rachunków?

**Time-Bucketed Union-Find** • Flink • `TIME_BUCKETED_UNION_FIND`

Gdy wiele rachunków zaczyna płacić do wspólnego odbiorcy, warto wiedzieć, czy powstała mała grupa, czy dołącza do niej kolejna sieć. Reguła śledzi rozmiar połączonego fragmentu. Nie potrzebuje listy wszystkich możliwych dróg między rachunkami.

### Jak przebiega łączenie

Każdy pierwszy kwalifikujący się przelew `POSTED` między różnymi rachunkami trafia równolegle do stałego przedziału godzinnego i dobowego, wyrównanych do czasu UTC. System wybiera fragment na podstawie identyfikatora odbiorcy. Domyślnie jest 16 fragmentów na przedział. W obrębie fragmentu połączenie działa w obie strony i nie zależy od waluty.

Nowy rachunek tworzy jednoelementową grupę. Program znajduje reprezentantów obu stron. Jeśli są różni, dołącza mniejszą grupę do większej i aktualizuje rozmiar. Przy remisie wybiera leksykograficznie mniejszy identyfikator. Skraca drogę do reprezentanta przy kolejnych odczytach. Ponowny przelew wewnątrz grupy nie zwiększa jej liczebności.

### Kiedy pojawia się sygnał

| Kolejny przelew do B | Rozmiar | Wynik w danym fragmencie |
| --- | --- | --- |
| A → B | 2 | Brak sygnału. |
| D → B | 3 | Pierwsze osiągnięcie progu. |
| E → B | 4 | Przekroczenie kolejnej granicy. |
| F → B | 5 | Brak nowej emisji. Następna granica to 8. |

Po połączeniu grup reguła sprawdza pierwsze osiągnięcie co najmniej 3 węzłów, potem przejścia przez kolejne potęgi dwójki względem większej grupy. Skok przez kilka granic daje jeden wynik na przedział. Sygnał trafia do **reprezentanta**, z czasem i dowodem przelewu łączącego. Zawiera `fragment_size`, `epoch_end_ms`, `epoch_duration_ms` i `shard_count`. Zakres wskazuje długość przedziału oraz numer fragmentu.

> Reprezentant nie musi być organizatorem grupy. Przy wielu fragmentach `truncated=true`. Limit 4 096 węzłów na fragment może wykluczyć kolejne połączenia wymagające nowych węzłów. Stan znika po zamknięciu przedziału. Nie sumuj rozmiarów z godziny, doby ani różnych fragmentów.

Kod · [BucketedUnionFindDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/BucketedUnionFindDetector.java) [FlinkOptions.java](../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java)

## 02. Jak silne jest powiązanie ze zdarzeniem?

**Risk / Taint Propagation** • Oracle i Java • `GRAPH_TAINT` oraz `GRAPH_TAINT_TARGET`

Które rachunki lub identyfikatory mają najsilniejszą ścieżkę od wykrytego wzorca? Metoda osłabia znaczenie starszych i mniej jednoznacznych relacji. Punkt startowy otrzymuje wartość 1 z racji wykrycia wzorca. Nie wymaga wpisu na liście sprawców.

### Skąd bierze się wynik

| Typ relacji | Waga bazowa | Uzasadnienie interpretacji |
| --- | --- | --- |
| `TRANSFER` | 0,95 | Zarejestrowano bezpośrednią płatność. |
| `SHARED_CARD` | 0,85 | Z płatnością powiązano token karty. |
| `SHARED_DEVICE` | 0,60 | Z urządzenia może korzystać kilka osób. |
| `SHARED_IP`, `SHARED_MERCHANT` | 0,15 | Wspólna sieć lub sklep mogą łączyć wielu klientów. |
| Inna relacja | 0,25 | Wartość zapasowa w kodzie. |

Waga aktualna to waga bazowa pomnożona przez `2^(-wiek / horyzont)`. Po 24 h przy domyślnym horyzoncie pozostaje połowa wagi. Dalej reguła mnoży wynik poprzedniego węzła przez aktualną wagę i przez 0,5. Pomija powroty do startu oraz wyniki poniżej 0,01. Dla każdego celu zachowuje najsilniejszą ścieżkę. Wiele słabych połączeń nie sumuje się w jeden silny wynik.

### Przykład i dowody

Przy dwóch świeżych przelewach B → C → F pierwszy krok daje 1 × 0,95 × 0,5 = **0,475**, drugi **0,225625**. Równoległe bezpośrednie powiązanie B z adresem IP daje 0,075. Przy równych pozostałych warunkach analityk może sprawdzić F przed wspólnym IP.

`GRAPH_TAINT` na B podaje `maxPropagatedScore` i `reachableSubjects` oraz dowody najsilniejszej ścieżki. Do ośmiu celów o najwyższej wartości dostaje `GRAPH_TAINT_TARGET` z `propagatedScore` i własną ścieżką. Podsumowanie może mieć wartość zero, jeśli żaden cel nie przejdzie filtra.

> Wynik 0,475 nie oznacza 47,5% prawdopodobieństwa nadużycia ani części przelanej kwoty. Wagi są stałymi w kodzie. Dla grafu liczy się obecność relacji w horyzoncie. Kolejność przelewów na ścieżce trzeba sprawdzić osobno.

Kod · [OracleGraphAnalytics.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) [OracleGraphAnalyticsTest.java](../signal-oracle/src/test/java/io/bankstream/oracle/OracleGraphAnalyticsTest.java)

## 03. Ile operacji i ilu kontrahentów?

**Star-Schema Windowed Counters** • Flink • `VELOCITY`, `FAN_IN`, `FAN_OUT` i `SHARED_IDENTIFIER`

Trzy wpłaty od jednego kontrahenta i trzy wpłaty od trzech kontrahentów mają tę samą liczebność. Tylko druga sytuacja spełnia domyślny warunek koncentracji. Rozróżnienie pomaga ocenić, czy wzrosła częstotliwość, czy poszerzył się krąg płatników.

### Jedna płatność w kilku rolach

Z pierwszego kwalifikującego się księgowania powstają dwa wpisy dla rachunków oraz po jednym dla każdego dostępnego tokenu karty, urządzenia, IP i akceptanta. Każdy wpis trafia do osobnego licznika według podmiotu, roli i waluty. Dla tokenu kontrahentem jest rachunek nadawcy. System nie miesza PLN z EUR.

| Wynik | Warunek domyślny w jednym oknie | Podmiot i zakres |
| --- | --- | --- |
| `VELOCITY` | Co najmniej 3 operacje, także powtórzone. | Każdy podmiot w danej roli i walucie. |
| `FAN_IN` | Co najmniej 3 różnych nadawców. | Odbiorca, np. `INCOMING:PLN`. |
| `FAN_OUT` | Co najmniej 3 różnych odbiorców. | Nadawca, np. `OUTGOING:PLN`. |
| `SHARED_IDENTIFIER` | Co najmniej 3 rachunki nadawców z tym samym tokenem. | Np. `CARD:K7`, zakres `ASSOCIATED_ACCOUNT:PLN`. |

### Co trafia do raportu

Po zamknięciu pięciominutowego okna `VELOCITY` zwraca `transaction_count_5m` i sumę w najmniejszych jednostkach, np. `amount_minor_5m_PLN` = 115 000 groszy dla B. Pozostałe trzy reguły zwracają `distinct_counterparties_5m`. Razem z nimi powstaje szkic opisany w rozdziale 07. Czas wyniku to koniec okna.

Program przechowuje do ośmiu leksykograficznie najmniejszych identyfikatorów transakcji. Przy dziewięciu wpłatach `truncated=true` może wynikać wyłącznie ze skrócenia dowodów. Licznik i suma nadal uwzględniają wszystkie przyjęte wpisy.

> Okna są stałe. Wpłaty o 10:04:58, 10:04:59 i 10:05:00 dzielą się na dwa okna. Same nie wywołają `FAN_IN`. Próg `fan-threshold` jest wspólny dla liczności i różnorodności, a jego zmiana wpływa też na szkice.

Kod · [StarCounterDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/StarCounterDetector.java) [DistinctSketch.java](../signal-flink/src/main/java/io/bankstream/flink/detector/DistinctSketch.java) [FlinkOptions.java](../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java)

## 04. Jak korekta trafia do grafu?

**CDC to Dedicated Graph/OLAP** • Kafka i Oracle • Rejestr zmian transakcji i relacji

Analityk otwiera sprawę po odwróceniu płatności. Czy nadal zobaczy przelew jako aktywną relację? Po zapisaniu korekty w Oracle relacja przestaje być aktywna. Wcześniejszy sygnał może nadal opisywać to, co system zaobserwował w chwili księgowania.

### Jak powstaje rejestr zmian

CDC oznacza tu przekazywanie kolejnych zmian przez aplikację. Flink zapisuje zaakceptowane wersje do `transactions.canonical.v1`, a zmiany relacji do `graph.edges.v1`. Odbiorca w usłudze Spring zapisuje je do tabel Oracle. Na tych tabelach działa graf `bs_transaction_graph`. W tej wersji nie ma osobnego silnika kostek OLAP ani odczytu dziennika źródłowej bazy.

| Zdarzenie dla T4 | Zapis i skutek |
| --- | --- |
| Wersja 1, `POSTED`, B → C, K7 | Aktywny przelew i aktywne powiązanie B z K7. Każda relacja ma identyfikator wyliczony z T4 i jej typu. |
| Powtórzenie wersji 1 | W okresie deduplikacji Flink pomija duplikat. Oracle również chroni aktualny stan przed starszą lub równą wersją. |
| Wersja 2, B → F, bez karty | Ten sam identyfikator przelewu wskazuje teraz F. Dla brakującego typu karty powstaje wpis `active=false` ze starymi końcami. |
| Wersja 3, `REVERSED` | Pozostała aktywna relacja przelewu otrzymuje `active=false`. |

### Co to zmienia dla sprawy

Projekcja, czyli zapis aktualnego stanu w Oracle, zatwierdza grupę rekordów przed potwierdzeniem postępu odczytu w Kafka. Po wznowieniu może ponownie otrzymać te same wersje. Porównanie rewizji chroni stan, a osobna tabela zachowuje wersje sygnałów. Sam CDC **nie emituje sygnału o ryzyku**.

Zmiana krawędzi nie przelicza automatycznie wcześniejszych okien ani ukończonych analiz. Przy nowej rewizji sygnału startowego moduł porównuje wyniki i wycofuje brakujące pozycje. Zapisuje je przed wysyłką w tabeli `bs_graph_outbox`.

> Filtr czasu działa na aktualnych wersjach relacji. Aby odtworzyć stan sprzed korekty, potrzebna jest zachowana historia zmian i kontrolowane odtworzenie danych. Samo ustawienie wcześniejszej daty zapytania nie wystarczy.

Kod · [CanonicalLifecycle.java](../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) [KafkaProjection.java](../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) [OracleSignalStore.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) [schema.sql](../signal-oracle/src/main/resources/oracle/schema.sql)

## 05. Czy odbiorca jest nowy dla nadawcy?

**Bounded Temporal Adjacency Lists** • Flink • `BOUNDED_ADJACENCY`

Nowy odbiorca może mieć znaczenie, gdy pojawia się tuż po serii nietypowych wpływów. Reguła odpowiada na wąskie pytanie o ostatnią dobę aktywności nadawcy. Nie potrzebuje do tego zapytania do całej historii banku.

### Jak działa lista ostatnich odbiorców

Dla każdego nadawcy system przechowuje identyfikatory odbiorców i czas ostatniego kwalifikującego się księgowania do każdego z nich. Waluty są rozpatrywane łącznie. Rejestr aktualizuje się po każdej takiej płatności, nawet jeśli nie powstanie sygnał.

Czasem odniesienia jest największy dotychczas zaobserwowany czas operacji dla nadawcy w utrzymywanym stanie. Spóźniona płatność w granicach historii nie cofa tego czasu ani daty ostatniego kontaktu. Wpisy sprzed dokładnie 24 h i starsze wypadają z listy. Zegary Flinka usuwają też stare pozycje w okresach bez nowych przelewów danego nadawcy.

### Kiedy pojawia się sygnał

| Operacja B | Stan po operacji | Co otrzymuje analityk |
| --- | --- | --- |
| Poniedziałek 10:00, do C | C | Sygnał dla B, liczba odbiorców 1. |
| Poniedziałek 10:04, do C | C | Aktualizacja daty bez nowego sygnału. |
| Poniedziałek 10:10, do F | C, F | Sygnał dla B, liczba odbiorców 2. |
| Wtorek 10:04, do C | F, C | Poprzedni kontakt z C właśnie wygasł. Kolejny sygnał z liczbą 2. |

Jeśli odbiorcy nie było w aktualnej historii i pozostał na liście po jej skróceniu, system podaje `observed_new_counterparty` = 1 oraz `outgoing_degree_24h`. Dowodem jest bieżąca transakcja. Aby odczytać identyfikator odbiorcy, otwórz tę transakcję.

> Domyślnie lista mieści 128 odbiorców. Po przekroczeniu limitu wypada najdawniej widziany. Do końca okresu, w którym brak wpisu może wpływać na wynik, kolejne sygnały mają `truncated=true`. „Nowy” oznacza niewidoczny w zachowanej historii. Może to być znany dostawca opłacany raz w miesiącu.

Kod · [AdjacencyDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/AdjacencyDetector.java) [FlinkOptions.java](../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java)

## 06. Szybki przepływ i powrót pieniędzy

**Incremental Graph Motif Detection** • Flink • `RAPID_RELAY` i `CIRCULAR_TRANSFER_3`

Czy po otrzymaniu pieniędzy rachunek szybko wysyła podobną kwotę dalej? Czy kolejny przelew zamyka obieg? System łączy nowe zdarzenie z pasującymi wcześniejszymi wpisami, dzięki czemu nie musi ponownie przeszukiwać całej sieci.

### Jak powstaje ścieżka A → B → C

Każdy pierwszy kwalifikujący się przelew między różnymi rachunkami trafia do porównania jako wpływ i jako wypływ. Wspólnym kluczem jest pośrednik B. C musi być różne od A. Druga operacja musi nastąpić później, w ciągu godziny, w tej samej walucie. Mniejsza kwota podzielona przez większą musi wynosić co najmniej 0,65. Kwota zerowa wyklucza dopasowanie.

| Wzorzec | Dodatkowy warunek | Sygnał i dowody |
| --- | --- | --- |
| A → B → C | Od pierwszego do drugiego przelewu upłynęło do 10 min włącznie. | `RAPID_RELAY` dla B, `duration_ms` i `amount_similarity`, dwa ID. |
| A → B → C → A | Trzeci przelew jest późniejszy od drugiego, w tej samej walucie i do 60 min od pierwszego. Podobieństwo trzeciej kwoty do pierwszej wynosi co najmniej 0,65. | `CIRCULAR_TRANSFER_3` dla A, `duration_ms` i `closing_amount_similarity`, trzy ID. |

### Dwa przykłady graniczne

**100 zł, 98 zł, 97 zł w sześć sekund.** W demonstracji przelewy następują co trzy sekundy. Para spełnia warunek szybkiego przekazania. Powrót 97 zł do A daje podobieństwo zamknięcia 0,97 i czas cyklu 6 000 ms.

**100 zł, 65 zł, 90 zł po 0, 15 i 40 minutach.** Cykl spełnia warunki. Pierwsza para nie daje szybkiego przekazania. Program nie wymaga, aby obieg składał się wyłącznie z szybkich par.

> Bufory wpływów, wypływów, ścieżek i przelewów zamykających mieszczą domyślnie po 64 wpisy na odpowiedni klucz. Pozwalają dopasować zdarzenia dostarczone poza kolejnością. Usunięcia mogą ograniczyć wyniki. Jedna płatność może pasować do wielu par. Nie sumuj ich kwot jako odrębnych przepływów.

Kod · [MotifDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/MotifDetector.java) [MotifDataStreamIT.java](../signal-flink/src/test/java/io/bankstream/flink/MotifDataStreamIT.java) [Scenario.java](../signal-demo/src/main/java/io/bankstream/demo/Scenario.java)

## 07. Ilu odbiorców widać o krok lub dwa dalej?

**Neighborhood Sketching** • Flink • `NEIGHBORHOOD_SKETCH`

Rachunek może płacić do jednego pośrednika, który rozsyła środki szerzej. System pokazuje zarówno bezpośrednią różnorodność kontaktów, jak i zasięg przez pośredników. Dla dużego zbioru kontaktów wystarcza oszacowanie, jeśli użytkownik zna jego dokładność.

### Dlaczego powtórzenie nie liczy się jak nowy kontakt

Program przekształca identyfikator w powtarzalny zapis liczbowy. Wybiera jeden ze 128 rejestrów i aktualizuje go tylko wtedy, gdy nowa wartość wskazuje rzadszy układ bitów. Ten sam identyfikator zawsze wnosi tę samą informację. Z rozkładu maksimów i liczby pustych rejestrów można oszacować liczebność zbioru. To mechanizm typu HyperLogLog.

| Wariant | Kiedy i dla kogo | Co mierzy |
| --- | --- | --- |
| Jeden krok | Przy emisji `FAN_IN`, `FAN_OUT` lub `SHARED_IDENTIFIER` dla tego samego podmiotu i zakresu. | `estimated_unique_neighbors_5m`. Próg sprawdza lista różnych kontaktów, a szkic niezależnie podaje szacunek. |
| Dwa kroki | Dla pierwszego nadawcy, gdy zaokrąglony szacunek osiągnie próg, domyślnie 3. Zakres np. `TWO_HOP_RELAY:PLN`. | `estimated_unique_relay_neighbors_5m`. Liczą się różne końce pasujących ścieżek w oknie czasu drugiego przelewu. |

Oba warianty publikują wynik po zamknięciu stałego okna 5 min. Pierwszy zachowuje dowody licznika. Drugi zawiera jedną przykładową parę transakcji i dziedziczy ograniczenia ścieżek. Wystarcza ścieżka z rozdziału 06 mieszcząca się w godzinie, również bez szybkiego przekazania.

### Jak rozumieć błąd

Pole `relative_standard_error` wynosi 1,04 / √128, czyli około **9,2%**. To miara zmienności estymatora, nie gwarantowana granica błędu. Po przekroczeniu limitu dokładnej listy, domyślnie 128 lub więcej przy wyższym progu, także licznik kontrahentów używa zaokrąglonego szacunku, co najmniej równego limitowi.

> Kiedy A płaci tylko B, a B przekazuje porównywalne kwoty do C, D i E, A może otrzymać wynik dwukrokowy bez `FAN_OUT`. Przy wyniku bliskim progowi sprawdź transakcje, zwłaszcza gdy decyzja zależy od jednego odbiorcy.

Kod · [DistinctSketch.java](../signal-flink/src/main/java/io/bankstream/flink/detector/DistinctSketch.java) [StarCounterDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/StarCounterDetector.java) [MotifDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/MotifDetector.java) [DistinctSketchTest.java](../signal-flink/src/test/java/io/bankstream/flink/detector/DistinctSketchTest.java)

## 08. Które podmioty tworzą lokalną grupę?

**Temporal Label Propagation** • Oracle i Java • `GRAPH_TEMPORAL_LABEL`

Czy powiązania badanego rachunku skupiają się wokół wspólnego otoczenia? Metoda szuka lokalnej grupy przez wielokrotne porównywanie sąsiedztw. Pomaga zdecydować, czy analizę pojedynczej płatności warto rozszerzyć o powtarzające się powiązania.

### Jak działa głosowanie

1. Każdy węzeł otrzymuje początkowo własny identyfikator jako etykietę. Węzłem może być także urządzenie, karta, adres IP lub akceptant.
2. Dla każdego węzła program zbiera głosy jego dostępnych sąsiadów po kierunkach opisanych we wprowadzeniu. Relacja oddaje głos na aktualną etykietę sąsiada z wagą zależną od typu i wieku, jak w rozdziale 02. Głosy na tę samą etykietę sumują się.
3. Bieżąca etykieta zyskuje premię równą 10% sumy wag wychodzących. Zastępuje ją tylko silniejsza propozycja. Węzły są przetwarzane w kolejności identyfikatorów, a zmiana jest od razu widoczna w tej samej rundzie.
4. Obliczenia kończą się po rundzie bez zmian albo po osiągnięciu limitu, domyślnie 10 rund. Moduł zlicza wszystkie węzły o końcowej etykiecie podmiotu startowego.

### Co oznacza wynik

Przyjmijmy, że dwa głosy mają odpowiednio wagi 0,60 i 0,15, a żaden nie popiera obecnej etykiety. Premia za pozostanie wynosi 0,075. Głos o wadze 0,60 wystarcza do zmiany. W kolejnej rundzie sąsiedzi mogą już głosować inaczej.

| Pole podsumowania | Przykład odczytu |
| --- | --- |
| `localCommunitySize` | 6 oznacza sześć węzłów o tej samej etykiecie, łącznie ze startowym. |
| `iterations` | 4 oznacza cztery wykonane rundy. |
| `changesLastRound` | 0 oznacza stabilizację. Wynik dodatni przy limicie rund wskazuje, że podział mógł się jeszcze zmienić. |

> Dla kwalifikującej się próbki powstaje jedno podsumowanie na podmiocie startowym, bez progu liczebności. Dowody prowadzą do węzła wybranej etykiety i sygnału źródłowego. Wynik nie zawiera listy członków. Sześć węzłów nie oznacza sześciu klientów ani potwierdzonej współpracy.

Kod · [OracleGraphAnalytics.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) [GraphSample.java](../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java) [application.properties](../signal-service/src/main/resources/application.properties)

## 09. Które powiązania sprawdzić najpierw?

**Streaming Personalized PageRank** • Oracle i Java • `GRAPH_PERSONALIZED_PAGERANK` oraz `GRAPH_PAGERANK_TARGET`

Jeżeli pieniądze z kilku odgałęzień sieci trafiają do tego samego odbiorcy, pojedyncza ścieżka może nie wyjaśnić jego znaczenia. PageRank uwzględnia wiele dróg jednocześnie. Pozwala uporządkować podmioty w otoczeniu danej sprawy.

### Jak system rozdziela uwagę między podmioty

Na początku cała wartość 1 przypada podmiotowi startowemu. W każdej rundzie 0,15 trafia z powrotem do tego podmiotu. Każdy węzeł rozdziela 85% swojej poprzedniej wartości między dostępne relacje proporcjonalnie do ich wag z rozdziału 02. Gdy w próbce nie widać dalszej drogi, tę część otrzymuje podmiot startowy.

**Przykład pierwszej rundy.** B ma dwa równie świeże przelewy do C i F, bez innych połączeń. B otrzymuje 0,15, a C i F po 0,425. Jeżeli oba prowadzą dalej do G, w kolejnej rundzie G może zebrać wkład z obu dróg. Metoda z rozdziału 02 wybrałaby tylko silniejszą ścieżkę lub jedną z równych.

### Kiedy wyniki są gotowe

Po każdej rundzie moduł sumuje bezwzględne zmiany wyników wszystkich węzłów. Kończy, gdy suma spadnie do 0,0001 lub niżej albo po osiągnięciu limitu, domyślnie 10 rund. Nowy sygnał startowy powoduje osobne obliczenie na własnej próbce. System nie aktualizuje jednego rankingu całego banku po każdym przelewie.

| Sygnał | Zawartość |
| --- | --- |
| `GRAPH_PERSONALIZED_PAGERANK` | Dla startu podaje `seedRank`, najwyższy wynik poza startem `maxNeighborRank`, `iterations` i sumę zmian `l1Residual`. |
| `GRAPH_PAGERANK_TARGET` | Do ośmiu najwyżej sklasyfikowanych innych podmiotów otrzymuje `personalizedRank` i `l1Residual`. |

> Duża końcowa zmiana oznacza, że kolejność może być wrażliwa na liczbę rund. Dowód przedstawia jedną drogę odkrytą w próbce, choć na wynik mogło złożyć się wiele dróg. Porównuj przede wszystkim podmioty w obrębie tej samej analizy.

Kod · [OracleGraphAnalytics.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) [GraphSample.java](../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java) [OracleGraphAnalyticsTest.java](../signal-oracle/src/test/java/io/bankstream/oracle/OracleGraphAnalyticsTest.java)

## 10. Co wydarzyło się po odmowie?

**Temporal CEP** • Flink • `TEMPORAL_CEP`

Czy po odmowie pojawiło się księgowanie z tego samego rachunku? Typowe wyjaśnienie to udana ponowna próba zakupu. Jeśli jednak zmienił się odbiorca albo karta, warto ustalić, czy oba zdarzenia w ogóle należą do tej samej sprawy.

### Jak program porządkuje zdarzenia

CEP oznacza rozpoznawanie sekwencji zdarzeń. Ta implementacja grupuje odmowy `DECLINED` i pierwsze kwalifikujące się księgowania `POSTED` według rachunku nadawcy. Czeka na postęp czasu zdarzeń, aby obsłużyć wpisy dostarczone w zmienionej kolejności.

Dla danego nadawcy program zapamiętuje ostatnią odmowę. Szuka pierwszego księgowania późniejszego o więcej niż zero i najwyżej 300 000 ms. Po dopasowaniu zużywa odmowę. Nowa odmowa zastępuje starszą. Przy wielu zdarzeniach o identycznym czasie program porządkuje je po identyfikatorze, najpierw sprawdza księgowanie wobec wcześniejszej odmowy, potem zapamiętuje pierwszą odmowę z tej grupy.

| Zdarzenia dla jednego nadawcy | Wynik |
| --- | --- |
| Odmowa o 10:00:10, księgowanie o 10:00:15 | Jeden sygnał, `decline_to_post_ms` = 5 000. |
| Odmowy o 10:00 i 10:02, księgowania o 10:03 i 10:04 | Para 10:02 i 10:03. Drugie księgowanie nie wykorzysta ponownie tej odmowy. |
| Odmowa i księgowanie w tej samej milisekundzie, bez wcześniejszej odmowy | Brak sygnału. |
| Księgowanie po dokładnie 5 min lub po 5 min i 1 ms | W pierwszym przypadku jest dopasowanie, w drugim odmowa wygasła. |

### Co otworzyć w sprawie

Sygnał trafia do nadawcy z czasem i ID księgowania. W `evidence` znajdują się kolejno identyfikatory odmowy oraz księgowania. Reguła nie wymaga zgodności kwoty, waluty, odbiorcy, karty ani identyfikatora transakcji. Sama autoryzacja nie kończy sekwencji.

> Domyślnie oczekują najwyżej 64 zdarzenia na nadawcę. Nadmiarowe wpisy są pomijane. System zlicza pominięcia i oznacza możliwy wpływ na dopasowania przez `truncated`. Brak wyniku przy przepełnieniu nie wyklucza sekwencji.

Kod · [TemporalCepDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/TemporalCepDetector.java) [FlinkOptions.java](../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) [Scenario.java](../signal-demo/src/main/java/io/bankstream/demo/Scenario.java)

## 11. Jak rozróżnić rachunek, klienta i kartę?

**Entity Resolution Graph** • Flink i Oracle • Tożsamość węzłów oraz obserwowane relacje

Identyczny numer w dwóch systemach źródłowych może znaczyć coś innego. System opiera się na stabilnych tokenach dostarczonych przez bank. Rozdziela typy obiektów i rejestruje wspólne użycie identyfikatorów. Nie scala osób na podstawie podobieństwa nazwiska ani korzystania z jednego urządzenia.

### Jedna płatność widziana jako sieć

Załóżmy, że nadawca ma identyfikator 17, odbiorca 28, a karta także 17. Po przyjęciu księgowania powstają odrębne węzły `ACCOUNT:17`, `ACCOUNT:28` i `CARD:17`. Ewentualne pozostałe tokeny są opcjonalne. Każda relacja zawiera ID transakcji, czas, rewizję i status aktywności.

| Od nadawcy do | Typ relacji | Co wiadomo |
| --- | --- | --- |
| `ACCOUNT:28` | `TRANSFER` | Rachunek 17 zapłacił rachunkowi 28. |
| `CARD:17` | `SHARED_CARD` | Przy operacji nadawcy pojawił się token karty 17. |
| `DEVICE:D` | `SHARED_DEVICE` | W danych wystąpiło urządzenie D. |
| `IP:I` | `SHARED_IP` | Źródło podało token adresu sieciowego. |
| `MERCHANT:M` | `SHARED_MERCHANT` | Operacja ma oznaczenie akceptanta M. |

### Kiedy powstaje sygnał

Już pojedyncze księgowanie tworzy relację, nawet jeśli jej nazwa zawiera `SHARED`. Dopiero licznik z rozdziału 03 wystawia `SHARED_IDENTIFIER` po zaobserwowaniu wymaganej liczby różnych nadawców w jednej walucie i jednym oknie. Sam mechanizm identyfikacji publikuje wersje transakcji i krawędzie. Nie wystawia odrębnego alarmu o wspólnej własności.

### Jak zbudować widok klienta

Bank zasila tabelę `bs_customer_link` okresami ważności powiązań. Widok `bs_tx_customer_v` wybiera je na moment płatności, od początku okresu włącznie do końca wyłącznie. Widok `bs_customer_profile_v` pokazuje dzisiejsze powiązania i liczbę aktywnych cech z ostatnich 24 h. Zachowaj role i usuń powtórzenia tej samej obserwacji. Rachunek wspólny, karta firmowa i terminal kasowy wymagają osobnej interpretacji.

> Typ oddziela kartę 17 od rachunku 17. Dwa różne rachunki o numerze 17 z różnych źródeł bank musi rozróżnić już w tokenie wejściowym. W kontrakcie nie ma pola `customerId`.

Kod · [TransactionEvent.java](../signal-contracts/src/main/java/io/bankstream/contracts/TransactionEvent.java) [ResolvedTransaction.java](../signal-flink/src/main/java/io/bankstream/flink/model/ResolvedTransaction.java) [CanonicalLifecycle.java](../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) [GraphEdge.java](../signal-contracts/src/main/java/io/bankstream/contracts/GraphEdge.java)

## 12. Jak znaleźć podobny układ relacji?

**Graph Embeddings + ANN** • Oracle i Java • `GRAPH_EMBEDDING`

Dwa rachunki mogą działać w podobny sposób, choć nigdy nie przelały sobie pieniędzy. Przykładowo oba płacą do wielu odbiorców, a część odbiorców przekazuje środki dalej. Wyszukiwanie podobieństwa podpowiada materiał porównawczy dla analityka.

### Z czego powstaje opis liczbowy

Każdy węzeł dostaje 32 liczby. Program odwzorowuje w nich typ węzła, przedział liczby wychodzących relacji oraz typy relacji i ich celów. Stosuje stałą funkcję przypisującą cechę do pozycji i znaku. Dlatego różne cechy mogą trafić na tę samą pozycję. Wagi uwzględniają wiek relacji.

W dwóch rundach program dodaje do pierwotnego opisu połowę ważonej średniej opisów sąsiadów z poprzedniej rundy. Tak do opisu B trafia również informacja o otoczeniu C. Wektor jest tworzony według reguł w kodzie, bez treningu na oznaczonych sprawach. Nie zawiera bezpośrednio kwot ani walut.

### Dwa tryby emisji

| Warunek | Wynik dla podmiotu startowego |
| --- | --- |
| Jest próbka z innym węzłem, porównanie wyłączone | `embeddingDimensions` = 32 i `localStructureNorm`, czyli długość wektora. Sam wektor nie trafia do sygnału. |
| `GRAPH_ANN_ENABLED=true` i wektor ma dodatnią długość | Oracle zapisuje opis i szuka jednego innego podmiotu z dostępnym wektorem o czasie nie późniejszym niż badany sygnał. |
| Znaleziono sąsiada | W tym samym sygnale pojawia się `nearestOtherSubjectCosineDistance`, a w dowodach identyfikator podobnego podmiotu przed dowodami źródłowymi. |

Wyszukiwanie ANN może użyć indeksu HNSW. Docelowa dokładność 90 w zapytaniu dotyczy wyszukiwania przybliżonego. Nie jest oceną skuteczności wykrywania nadużyć. Tabela przechowuje po jednym najnowszym wektorze na podmiot. Starsza wersja może być niedostępna dla historycznego porównania.

> Przy tym samym sposobie porównania odległość 0,04 wskazuje większe podobieństwo niż 0,40. Kod nie ustala progu alarmowego. Brak odległości może oznaczać wyłączoną funkcję lub brak kandydata. Sprawdź model działalności obu podmiotów.

Kod · [OracleGraphAnalytics.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) [OracleSignalStore.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) [vector-index.sql](../signal-oracle/src/main/resources/oracle/vector-index.sql) [application.properties](../signal-service/src/main/resources/application.properties)

## 13. Jak daleko od wzorca znajduje się cel?

**Landmark-Based Risk Distance** • Oracle i Java • `GRAPH_LANDMARK_DISTANCE` oraz `GRAPH_LANDMARK_TARGET`

Które rachunki są bezpośrednio powiązane z wykrytym zdarzeniem, a do których prowadzi pośrednik? Punktem odniesienia jest podmiot konkretnego sygnału startowego. System nie wymaga stałego katalogu rachunków o podwyższonym ryzyku.

### Dlaczego pierwsza znaleziona odległość jest najkrótsza

Program przegląda graf poziomami. Zaczyna od odległości 0 i najpierw odwiedza wszystkich dostępnych bezpośrednich sąsiadów. Dopiero potem rozwija następny poziom. Gdy po raz pierwszy zobaczy dany węzeł, zapisuje liczbę kroków i relację, którą do niego dotarł. W tak przeszukanej próbce krótsze połączenie zostałoby znalezione wcześniej.

**Przykład.** B przelał pieniądze do C, C do F, a B i D korzystają z urządzenia U. Załóżmy, że wszystkie te relacje mieszczą się w próbce i nie ma innych połączeń.

| Poziom | Osiągnięte węzły | Jak czytać dowód |
| --- | --- | --- |
| 0 | B | Punkt startowy, np. po wykryciu `FAN_IN`. |
| 1 | C oraz U | Jeden przelew B → C albo powiązanie B z urządzeniem U. |
| 2 | F oraz D | B → C → F opisuje dwa przelewy. B → U → D opisuje wspólne urządzenie. |

### Co publikuje system

Na B powstaje `GRAPH_LANDMARK_DISTANCE` z `landmarkReach` = 4, `oneHopSubjects` = 2 i `maxObservedDistance` = 2. Dowody podsumowania prowadzą do jednego z najdalszych węzłów. Do ośmiu najbliższych innych podmiotów otrzymuje `GRAPH_LANDMARK_TARGET` z `distanceFromSeed` i własną ścieżką. Przy równej odległości kolejność celów ustala identyfikator.

> Dwa kroki przez urządzenie i dwa przelewy mają tę samą odległość. Metoda nie waży relacji. Do oceny siły użyj rozdziału 02, a do sprawdzenia kolejności płatności rozdziału 06. Cel poza próbką ma odległość nieustaloną. Brak wyniku nie dowodzi braku połączenia.

Kod · [GraphSample.java](../signal-oracle/src/main/java/io/bankstream/oracle/GraphSample.java) [OracleGraphAnalytics.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java) [OracleGraphAnalyticsTest.java](../signal-oracle/src/test/java/io/bankstream/oracle/OracleGraphAnalyticsTest.java)

## 14. Jak powstaje aktualny profil?

**Incremental Graph Feature Store** • Wynik końcowy • `signals.features.v1`

System monitoringu może pobrać jeden rekord dla B zamiast każdorazowo wyszukiwać wszystkie płatności. Osobne zadanie Flinka łączy zatwierdzone sygnały online i grafowe według `subjectId`. Aktualizuje tylko profil, którego dotyczy zmiana. Profil to zestaw obserwacji z dowodami, bez jednej zbiorczej oceny ryzyka.

### Który wynik pozostaje w profilu

1. **Rozdzielenie obserwacji.** Kluczem w profilu jest algorytm i opcjonalny zakres. `VELOCITY/INCOMING:PLN` i `VELOCITY/OUTGOING:PLN` współistnieją. Dwa różne szybkie przekazania bez zakresu konkurują o jedną pozycję `RAPID_RELAY`.
2. **Wybór wersji.** Dla tego samego ID wygrywa wyższa rewizja. Przy różnych ID nowsza aktywna obserwacja wygrywa według czasu zdarzenia. Przy remisie wygrywa wyższa rewizja, a potem leksykograficznie mniejsze ID. Wycofanie innego ID nie usuwa aktualnej pozycji.
3. **Publikacja.** Pierwsza zaakceptowana zmiana uruchamia domyślnie 100 ms oczekiwania na następne zmiany tego podmiotu. Potem zadanie publikuje aktywne pozycje w `FeatureVector`. Odbiorca czeka również na zatwierdzenie przez Flink. Po upływie retencji zadanie publikuje zaktualizowany profil, również pusty, nawet bez kolejnej płatności.

| Pole | Jak używać |
| --- | --- |
| `subjectId` i `revision` | Klucz podmiotu i rewizja całego profilu. Rewizja jest niezależna od wersji pojedynczego sygnału. |
| `asOf` i `emittedAt` | Najpóźniejszy czas w utrzymywanym stanie, także z wycofań, oraz czas złożenia profilu. Sprawdź również `eventTime` każdej pozycji. |
| `retentionMillis` i `signals` | Domyślnie 24 h retencji stanu od zapisu i mapa aktywnych wyników. Odbiorca musi kontrolować wiek każdej obserwacji także przy braku nowych publikacji. |
| `truncated` | Ostrzeżenie o limicie profilu. Każdy sygnał ma też osobny znacznik ograniczeń. |

> Limit wynosi 64 kombinacje algorytmu i zakresu. Kolejna nowa kombinacja może zostać pominięta. Przy budżecie 512 KiB na treść sygnałów pierwszeństwo mają nowsze. Pojedyncze sygnały powyżej 16 KiB lub błędne są odrzucane wcześniej i liczone osobno.

Kod · [FeatureView.java](../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java) [FeatureViewJob.java](../signal-flink/src/main/java/io/bankstream/flink/view/FeatureViewJob.java) [FeatureVector.java](../signal-contracts/src/main/java/io/bankstream/contracts/FeatureVector.java) [FeatureViewTest.java](../signal-flink/src/test/java/io/bankstream/flink/view/FeatureViewTest.java)

## Od profilu do decyzji analityka

**Wróćmy do rachunku B i karty K7.** Poniżej pokazano wybór pól, które można zobaczyć po zamknięciu okna i przetworzeniu grafu. Przyjmujemy, że moduł grafowy jest włączony i zdążył odczytać wszystkie cztery operacje. Zestawienie ma charakter objaśniający.

| Profil i pozycja | Obserwacja | Następna czynność |
| --- | --- | --- |
| B • `BOUNDED_ADJACENCY` | T4, nowy odbiorca, jeden na liście. | Ustal, czy C był wcześniej znanym odbiorcą poza dobą obserwacji. |
| B • `RAPID_RELAY` | T1 i T4, 120 s, podobieństwo 0,90. | Otwórz obie płatności i porównaj tytuły. |
| B • `FAN_IN/INCOMING:PLN` | Trzy różne rachunki A, D, E. | Sprawdź, czy wpłaty wynikają z działalności B. |
| B • `VELOCITY/INCOMING:PLN` | Trzy operacje, łącznie 1 150 zł. | Nie dodawaj ponownie T1 jako osobnego wpływu z szybkiej pary. |
| C i K7 • `GRAPH_LANDMARK_TARGET` | Po jednym kroku od B. | C to odbiorca, K7 to karta. Tylko jedna z tych relacji oznacza przelew. |

### Jak sprawdzić wynik w systemie banku

Poza demonstracją dostęp wymaga certyfikatu, uprawnienia do zasobu i celu sprawdzenia. System rejestruje decyzję o dostępie. Wyszukiwanie list domyślnie oddaje do 50 wyników, maksymalnie 200. Aby wrócić do kwot i pełnych szczegółów płatności, użyj ID dowodów w systemie źródłowym.

- `GET /api/v1/customers/{customerId}/profile` podaje status klienta, czas odczytu oraz liczby rachunków, kart i aktywnych cech. Nie ujawnia szczegółów wspólnych instrumentów.
- `GET /api/v1/entities/ACCOUNT:B/features` zwraca najnowsze aktywne obserwacje według algorytmu i zakresu w Oracle.
- `GET /api/v1/entities/ACCOUNT:B/signals` pokazuje bieżące wersje wielu wystąpień, także wycofanych. `GET /api/v1/signals/{signalId}` otwiera konkretną obserwację.
- `GET /api/v1/entities/CARD:K7/neighborhood` ujawnia aktywne relacje karty. Domyślne okno wynosi 24 h, maksymalne 7 dni. Sprawdź `limitReached` i ustaw czas badanej sprawy.

> Oracle wybiera spośród aktywnych wystąpień. Po wycofaniu najnowszego może pokazać wcześniejsze. Profil Kafka nie przywraca go automatycznie. Różnice wynikają też z retencji oraz opóźnień. Przed decyzją porównaj ID, czas i wersję.

Kod · [SignalQueryController.java](../signal-service/src/main/java/io/bankstream/service/SignalQueryController.java) [OracleSignalStore.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) [FeatureView.java](../signal-flink/src/main/java/io/bankstream/flink/view/FeatureView.java) [openapi.yaml](openapi.yaml)

## Jedna karta, trzy rachunki, ilu klientów?

**Przykład niezależny od sprawy B.** W pięć minut ten sam token karty K9 pojawia się przy czterech księgowaniach w PLN. Analityk chce rozróżnić serię zakupów z jednego rachunku, użycie karty z kilkoma rachunkami i ewentualny udział różnych klientów.

| Czas i dowód | Rachunek nadawcy i kwota | Stan licznika karty K9 |
| --- | --- | --- |
| 11:00:15 • P1 | R1, 80 zł | 1 płatność, 1 rachunek. |
| 11:01:00 • P2 | R1, 20 zł | 2 płatności, nadal 1 rachunek. |
| 11:02:10 • P3 | R2, 60 zł | 3 płatności, 2 rachunki. Spełniony próg liczby operacji. |
| 11:04:50 • P4 | R3, 40 zł | 4 płatności, 3 rachunki. Spełniony również próg współdzielenia. |

### Co pojawi się w profilu karty

Gdy Flink zamknie okno o końcu 11:05, dla `CARD:K9` w zakresie `ASSOCIATED_ACCOUNT:PLN` powstaną trzy obserwacje. `VELOCITY` poda 4 płatności i 20 000 groszy. `SHARED_IDENTIFIER` poda 3 różne rachunki. `NEIGHBORHOOD_SKETCH` zwróci oszacowanie liczby kontaktów. Dowody każdej z nich obejmą P1, P2, P3 i P4.

Gdyby ostatnia płatność była w EUR, licznik PLN wskazałby 3 płatności o wartości 160 zł od 2 rachunków. W PLN pojawiłby się tylko sygnał częstotliwości. Pojedyncza płatność w EUR nie osiągnęłaby progu. W grafie powiązania karty z trzema rachunkami nadal byłyby widoczne po zapisaniu relacji.

### Jak ustalić liczbę klientów

Załóżmy, że według ewidencji banku R1 i R2 należą wyłącznie do klienta X, a R3 wyłącznie do Y. Wtedy cztery płatności dotyczą trzech rachunków i dwóch właścicieli. Udział X to 160 zł, a Y to 40 zł. Zestawienie powstaje po połączeniu danych banku z dowodami. Nie dodawaj ponownie 200 zł z profilu karty do sumy rachunków.

> Sprawdź, czy produkt dopuszcza powiązanie z wieloma rachunkami i czy token ma spójne znaczenie we wszystkich kanałach. Sam sygnał współdzielenia nie wskazuje osoby, która fizycznie użyła karty.

Kod · [StarCounterDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/StarCounterDetector.java) [DistinctSketch.java](../signal-flink/src/main/java/io/bankstream/flink/detector/DistinctSketch.java) [FlinkOptions.java](../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java)

## Które operacje uwzględnia monitoring?

**Rozróżniaj czas płatności, jej wersję i moment dotarcia do systemu.** Księgowanie może być widoczne w Oracle, choć nie przyczyniło się do bieżącego licznika. Ta różnica jest szczególnie ważna przy wyjaśnianiu reklamacji i porównywaniu monitoringu z raportem księgowym.

### Co dzieje się po przyjęciu rekordu

Źródło przesyła do `transactions.raw.v1` pełną wersję transakcji z rosnącą rewizją. Wymagane są ID transakcji, czas, nadawca, odbiorca, nieujemna kwota całkowita w najmniejszych jednostkach, trzyliterowy kod waluty i status. Flink przechowuje stan deduplikacji domyślnie 48 h od ostatniego zapisu dla identyfikatora.

| Sytuacja | Wpływ na obserwacje |
| --- | --- |
| `AUTHORIZED` | Zapis przyjętej wersji. Sama autoryzacja nie uruchamia liczników księgowań. |
| `DECLINED` | Może rozpocząć sekwencję CEP. Nie tworzy aktywnego przelewu. |
| Pierwszy terminowy `POSTED` | Oznaczenie `firstPosted`. Operacja trafia do detektorów księgowań i tworzy relacje. |
| Kolejny `POSTED` z wyższą rewizją | Aktualizuje stan i relacje. W okresie pamiętania wcześniejszego terminowego księgowania nie podbija ponownie liczników. |
| `CANCELLED` lub `REVERSED` | Wyłącza zapamiętane relacje poprzedniego księgowania. Nie odejmuje automatycznie pozycji z zamkniętego okna. |
| Ta sama lub starsza rewizja | Pominięcie w granicach retencji. |
| Czas nie późniejszy niż watermark | Dla nowej poprawnej wersji aktualizacja transakcji i relacji oraz wpis `PAST_ONLINE_WATERMARK`. Detektory online pomijają zdarzenie. |

### Jak wyjaśnić lukę

Dla każdej pozycji źródłowej sprawdź wynik w `transactions.decisions.v1`. System odróżnia przyjęcie, spóźnienie, duplikat, starszą rewizję, konflikt treści i błędne wejście. W Oracle widok `bs_open_repair_v` pokazuje otwarte problemy, w tym korekty i przekroczenia limitów. Niezależny odczyt porównuje pozycje źródłowe i opublikowane sygnały z zapisami w bazie. Zgodność potwierdza dostawę. Nie dowodzi wykrycia wszystkich możliwych wzorców.

Niepoprawne rekordy wejściowe kierowane są do `transactions.rejected.v1` z pozycją i przyczyną. Problemy z interpretacją rekordów przez projekcję mają osobny kanał `projection.rejected.v1`. Sprawdź też opóźnienia partycji oraz limity konkretnych detektorów.

> Po wygaśnięciu stanu Flink może nie rozpoznać duplikatu ani wszystkich dawnych powiązań wymagających wyłączenia. Dla długiego cyklu korekt trzeba dobrać retencję i przewidzieć odtworzenie historii poza bieżącym strumieniem.

Kod · [KafkaTransactionReader.java](../signal-flink/src/main/java/io/bankstream/flink/KafkaTransactionReader.java) [CanonicalLifecycle.java](../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) [KafkaProjection.java](../signal-service/src/main/java/io/bankstream/service/KafkaProjection.java) [LifecycleAndDetectorIT.java](../signal-flink/src/test/java/io/bankstream/flink/LifecycleAndDetectorIT.java)

## Co umożliwia pracę przy dużym ruchu?

**Największa korzyść dla analityka to możliwość odczytu gotowego profilu.** Gdy bank chce sprawdzić rachunek B, może pobrać ostatni zestaw obserwacji jednym kluczem. Koszt rozpoznania wzorców rozkłada się w czasie, w miarę napływu operacji. Jest to podstawa do skalowania usługi.

### Jak podzielona jest praca

| Mechanizm | Co zyskuje bank | Co może spowolnić system |
| --- | --- | --- |
| Partycje Kafka i podział według klucza we Flinku | Różne rachunki i tokeny mogą być przetwarzane równolegle. Kolejne wersje transakcji trafiają do wspólnego stanu. | Jeden duży akceptant lub popularne IP mogą obciążyć pojedynczy proces bardziej niż tysiące pozostałych kluczy. |
| Stan w lokalnym RocksDB i przyrostowe punkty kontrolne | Liczniki i bufory są aktualizowane na bieżąco. Po awarii można odtworzyć postęp. | Rozmiar stanu zależy także od liczby aktywnych kluczy. Wolny zapis punktów kontrolnych opóźnia widoczność wyników. |
| Ograniczenia historii, szkice i przedziały czasu | Można kontrolować liczbę pozycji przechowywanych dla pojedynczej grupy. | Mniejsze limity zmniejszają pokrycie. Łączenie wielu pasujących wpłat i wypłat nadal generuje dużo par. |
| Osobna analiza grafowa | Flink nie czeka na wykonanie zapytania do Oracle dla każdej płatności. Kilka metod korzysta ze wspólnej próbki. | Projekcja wszystkich zmian i kolejka analiz muszą nadążać oddzielnie. Szybki wynik online może mieć późny kontekst. |
| Osobny profil w Kafka | Kilka bliskich aktualizacji jednego rachunku może trafić do wspólnej publikacji. | Przy wielu odrębnych rachunkach grupowanie zmian daje mniejszy efekt. Duże profile zwiększają ruch sieciowy. |

### Jak czytać deklarację wydajności

Przy ocenie bank powinien pytać osobno o liczbę przyjętych operacji, liczbę przeanalizowanych zdarzeń, dostępność zatwierdzonych sygnałów i aktualność danych na ekranie. Potwierdzenie przyjęcia przez Kafka mierzy tylko początek tej drogi.

> W kodzie domyślna równoległość Flinka wynosi 1. Skrypt tworzenia tematów zakłada 24 partycje i 3 repliki. To ustawienia początkowe. Samo zwiększenie liczby partycji nie rozdzieli pracy nad jednym przeciążonym rachunkiem.

Kod · [SignalPipeline.java](../signal-flink/src/main/java/io/bankstream/flink/SignalPipeline.java) [FeatureViewJob.java](../signal-flink/src/main/java/io/bankstream/flink/view/FeatureViewJob.java) [FlinkOptions.java](../signal-flink/src/main/java/io/bankstream/flink/FlinkOptions.java) [create-topics.sh](../ops/create-topics.sh) [application.properties](../signal-service/src/main/resources/application.properties)

## Scenariusz 200 000 transakcji na sekundę

**Model pojemności, bez pomiaru produkcyjnego.** Załóżmy 200 000 nowych, terminowych księgowań na sekundę między różnymi rachunkami. Każde ma średnio dwa dodatkowe identyfikatory. Ruch jest stały. Pomijamy duplikaty i korekty. Celem jest obliczenie wymaganej pracy, a nie deklaracja osiągniętej przepustowości.

| Etap | Obliczenie | Wymagana skala |
| --- | --- | --- |
| Wejście | 200 000 × 300 s | 60 mln operacji w oknie 5 min. |
| Partycje wejściowe | 200 000 / 24 przy równym rozkładzie | Około 8 333 rekordów/s na partycję. |
| Liczniki | 200 000 × (2 role + 2 tokeny) | 800 000 wpisów wewnętrznych/s. |
| Graf | 200 000 × (1 przelew + 2 powiązania) | 600 000 zmian relacji/s plus 200 000 wersji transakcji/s. |
| Grupy rachunków | 200 000 × 2 przedziały | 400 000 aktualizacji wejściowych/s do Union-Find. |
| Stan wersji | 200 000 × 48 × 3 600 | Do 34,56 mld różnych ID w 48 h przy ciągłym takim ruchu. |

Nie dodawaj wpisów wewnętrznych do liczby płatności. Jedna płatność wywołuje pracę w kilku miejscach. Obliczenia nie obejmują jeszcze par przelewów, wyników, zapisu profili, kopii danych ani obciążenia po awarii.

### Dwa ograniczenia, które trzeba sprawdzić w pierwszej kolejności

**Zapis Oracle.** Projekcja zapisuje partię z jednej partycji w dzienniku i wspólnie przetwarza powtarzające się identyfikatory węzłów i relacji. Przy 200 tys. płatności na sekundę oraz trzech relacjach na każdą nadal trzeba obsłużyć 600 tys. zmian relacji na sekundę. Do kosztu zapisu dochodzą kopie danych źródłowych, decyzje i niezależna weryfikacja. Wydajność tego etapu wymaga odrębnego pomiaru.

**Pokrycie grup.** Domyślne 16 fragmentów po 4 096 miejsc daje 65 536 miejsc na węzły na przedział w całym zadaniu. Rachunek może zajmować miejsca w kilku fragmentach. Przy milionach rachunków trzeba zmierzyć odrzucenia i dobrać podział oraz pamięć.

> Model wskazuje, co musi udźwignąć infrastruktura. Rzeczywista liczba operacji na sekundę zależy także od rozkładu klientów, jednostkowego rozmiaru danych i częstości wzorców.

Kod · [StarCounterDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/StarCounterDetector.java) [CanonicalLifecycle.java](../signal-flink/src/main/java/io/bankstream/flink/CanonicalLifecycle.java) [BucketedUnionFindDetector.java](../signal-flink/src/main/java/io/bankstream/flink/detector/BucketedUnionFindDetector.java) [OracleSignalStore.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java)

## Ile analiz grafowych trzeba obsłużyć?

**Nawet niewielki udział sygnałów startowych może stworzyć dużą kolejkę.** Przy 200 tys. operacji/s jeden sygnał startowy na 1 000 operacji oznacza 200 analiz/s. Każdy punkt startowy wymaga pobrania próbki, obliczeń i publikacji wyników.

### Co oznacza konfiguracja usługi

Po włączeniu modułu pojedynczy harmonogram domyślnie pobiera do 8 sygnałów w cyklu. Przy dwóch skonfigurowanych typach oznacza to po 4 dla każdego. Od końca cyklu do następnego startu czeka 2 s. Nawet przy pominięciu czasu pracy daje to pułap **4 analiz/s łącznie** lub **2/s dla jednego typu**. Faktyczna wydajność będzie niższa. Pełna partia oczekujących publikacji może zająć cykl bez nowych analiz.

| Założona częstość obu typów łącznie | Napływ przy 200 tys./s | Porównanie z optymistycznym pułapem 4/s |
| --- | --- | --- |
| 1 na 100 000 operacji | 2/s | Możliwe tylko przy odpowiednim rozkładzie i czasie pracy. Wymaga pomiaru. |
| 1 na 10 000 operacji | 20/s | Co najmniej 5 razy więcej niż pułap. |
| 1 na 1 000 operacji | 200/s | Co najmniej 50 razy więcej. Przy 29 wynikach na analizę potrzeba obsłużyć do 5 800 wyników/s. |

### Jak ocenić ryzyko nieaktualnych profili

Przy 200 nowych analizach/s i obsłudze najwyżej 4/s po minucie może czekać co najmniej 11 760 dodatkowych analiz grafowych. Wtedy profil online może być świeży, lecz jego kontekst sieciowy pozostanie niepełny. Dodatkowo sygnały `FAN_IN` napływają falami po zamknięciu okien.

Przed zwiększeniem ruchu zmierz osobno rozkład obu typów startowych i czas analizy. Dobierz wielkość partii, harmonogram, wydajność bazy i odczytu kolejki. Instancje czasowo rezerwują pracę w Oracle. Po wygaśnięciu rezerwacji inna instancja może przejąć zadanie. Ponowna publikacja jest możliwa po awarii, więc odbiorca powinien sprawdzić identyfikator i rewizję.

> Kryterium gotowości to stabilna liczba oczekujących spraw i akceptowalny wiek najstarszej z nich, również po szczycie. Zmniejszanie próbki lub wyłączanie reguł wymaga ponownego zbadania, ile istotnych przypadków nadal wykrywamy.

Kod · [GraphWorker.java](../signal-service/src/main/java/io/bankstream/service/GraphWorker.java) [application.properties](../signal-service/src/main/resources/application.properties) [OracleSignalStore.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleSignalStore.java) [OracleGraphAnalytics.java](../signal-oracle/src/main/java/io/bankstream/oracle/OracleGraphAnalytics.java)

## Jak potwierdzić skalę i jakość wyników?

**Proponowany plan odbioru.** Przed próbą ustal osobne dopuszczalne opóźnienia dla szybkich wzorców, zamkniętych okien, grafu i profilu. Zapisz konfigurację sprzętu, liczbę partycji, równoległość, replikację, retencję, aktywne reguły i rozkład danych. Poniższe poziomy są propozycją testu, nie wynikiem pomiarów.

### Próba obciążeniowa

1. **Kalibracja.** Przygotuj reprezentatywne dane syntetyczne lub zatwierdzone dane testowe. Wpleć znane cykle, szybkie pary, zwykłe rozliczenia, odmowy, korekty, duplikaty i spóźnienia. Zapisz oczekiwane ID dowodów.
2. **Narastanie obciążenia.** Zwiększaj ruch przez 10, 50, 100 i 200 tys. operacji/s. Na każdym poziomie obserwuj wiele zamknięć okien. Na docelowym poziomie utrzymaj ruch przez godzinę, czyli 720 mln wejść. Sprawdź osobno próbę długotrwałą obejmującą pełne horyzonty 24 i 48 h.
3. **Przeciążenie i powrót.** Skieruj znaczną część operacji do wspólnego akceptanta, dodaj krótki szczyt 300 tys./s i kontrolowaną przerwę projekcji. Mierz czas odrobienia zaległości po powrocie do zwykłego obciążenia. Sprawdź też odtworzenie Flinka z punktu kontrolnego.

| Co mierzyć | Warunek pozytywnej oceny |
| --- | --- |
| Wejścia i kolejki | Potwierdzony rzeczywisty strumień wejścia. Po rozgrzaniu brak trwałego wzrostu zaległości Kafka, Oracle i publikacji grafowych. |
| Świeżość wyniku | Mediana, p95 i p99 spełniają uzgodnione limity. Dla par licz od ostatniego zdarzenia, dla okien od końca okna, dla profilu do odczytu zatwierdzonej wersji. |
| Kompletność i poprawność | Rozliczone wejścia, poprawne dowody i wycofania, brak dodatkowych spraw po powtórzeniu. Udział pominięć, przybliżeń i ograniczeń w zaakceptowanych granicach. |
| Użyteczność | Na oznaczonych sprawach sprawdź odsetek wykrytych przypadków i udział trafnych wskazań wśród przejrzanych spraw, osobno dla segmentów i reguł. |

> p99 to czas, w którym zmieściło się 99% obserwacji. Raportuj również liczbę brakujących wyników. Szybka odpowiedź dla łatwych przypadków może ukryć opóźnienia najaktywniejszych klientów.

Pomiary · [prometheus-rules.yml](../ops/prometheus-rules.yml) [process.md](architecture/process.md) [physical.md](architecture/physical.md)

## Jak sprawdzić wyniki na demonstracji?

**Scenariusz w projekcie jest odrębny od przykładu B i K7.** Zawiera dwa podobne rachunki rozliczeniowe, wspólne urządzenia, cykl trzech płatności, odmowę i odwrócenie operacji. Po uruchomieniu środowiska demonstracyjnego otwórz panel pod adresem `http://localhost:8082` i wybierz scenariusz prowadzony.

### Cztery kroki prezentacji

1. **Flink.** W pozycji „Three-transfer cycle” odczytaj identyfikatory płatności na 100, 98 i 97 zł. Sprawdź czas 6 s i podobieństwo zamknięcia 0,97. Przy odmowie i późniejszym księgowaniu odszukaj różnicę 5 s.
2. **Fan-in i Shared identifier.** W pierwszej grupie płatnicy wpłacają 126, 127 i 128 zł na ten sam rachunek. Daje to 381 zł, trzech nadawców oraz osobny sygnał na wspólnym urządzeniu. Późniejsze wypłaty 119, 118 i 117 zł pasują każda do każdej wpłaty. Dziewięć dopasowań dla tych sześciu przelewów nie oznacza dziewięciu wypłat.
3. **Oracle graph.** Porównaj odległość, najsilniejszą ścieżkę i ranking. Sprawdź, czy podobne rachunki mają dostępne porównanie wektorów. W demonstracji wyszukiwanie jest domyślnie aktywne, a utworzenie indeksu HNSW opcjonalne.
4. **Pipeline.** Odszukaj 25 rekordów scenariusza i 24 przyjęte wersje po pominięciu duplikatu. Sprawdź dwie nieaktywne relacje odwróconej płatności w rewizji 2 oraz profil zawierający sygnały z obu źródeł.

### Co potwierdzają testy projektu

Test `DemoFixtureIT` weryfikuje zestaw dziesięciu typów sygnałów online, wariant dwukrokowy oraz osiem typów grafowych. Korzysta z lokalnego Flinka, jednego fragmentu Union-Find i próbki grafowej w pamięci, bez zapytań do Oracle i bez ANN. `MotifDataStreamIT` sprawdza cykl przy dostarczeniu ostatniego przelewu jako pierwszego. `FeatureViewTest` bada m.in. wybór wersji profilu.

> Generator demonstracyjny pozwala zadać do 100 tys. operacji/s i do miliona operacji na przebieg. Zadane tempo nie potwierdza uzyskanego wyniku. Do długiego testu 200 tys./s potrzebne jest odrębne źródło obciążenia i pomiar wszystkich etapów.

Materiały · [Instrukcja demonstracji](../signal-demo/README.md) [Scenario.java](../signal-demo/src/main/java/io/bankstream/demo/Scenario.java) [DemoFixtureIT.java](../signal-demo/src/test/java/io/bankstream/flink/DemoFixtureIT.java) [GraphFixture.java](../signal-demo/src/test/java/io/bankstream/oracle/GraphFixture.java) [FeatureViewTest.java](../signal-flink/src/test/java/io/bankstream/flink/view/FeatureViewTest.java)
