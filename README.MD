# Taller: Operadores de Programación Reactiva

Implementación del taller sobre operadores de programación reactiva usando **RxJava 2** y **Reactor**, con un ejemplo propio de buscador con debounce.

> **Equipo:**
> - Brayan Presiga Sepulveda - 0000301424
> - Juan David Sanchez Roldan - 0000340321
> - Yuly Dayana Rodríguez Salcedo - 0000305314

---

## Estructura del proyecto

```
.
├── pom.xml
├── README.MD
└── src
    └── main
        └── java
            └── com
                └── workshop
                    ├── Examples
                    │   ├── MyCustomExample
                    │   │   └── SearcherWithDebounce.java
                    │   ├── Reactor
                    │   │   ├── FilterOperatorExample.java
                    │   │   ├── FlatMapOperatorExample.java
                    │   │   ├── MapOperatorExample.java
                    │   │   ├── MergeOperatorExample.java
                    │   │   └── ZipOperatorExample.java
                    │   └── RxJava
                    │       ├── FilterOperatorExample.java
                    │       ├── FlatMapOperatorExample.java
                    │       ├── MapOperatorExample.java
                    │       ├── MergeOperatorExample.java
                    │       └── ZipOperatorExample.java
                    └── main.java
```

---

## Dependencias

```xml
<!-- RxJava 2 -->
<dependency>
    <groupId>io.reactivex.rxjava2</groupId>
    <artifactId>rxjava</artifactId>
    <version>2.2.21</version>
</dependency>

<!-- Reactor Core -->
<dependency>
    <groupId>io.projectreactor</groupId>
    <artifactId>reactor-core</artifactId>
    <version>3.4.11</version>
</dependency>
```

---

## Cómo ejecutar

La clase principal `com.workshop.main` contiene tres métodos que pueden activarse según lo que se quiera ejecutar:

```java
private static void executeRxJavaExamples()   // Ejemplos con RxJava
private static void executeReactorExamples()   // Ejemplos con Reactor
private static void executeMyCustomExample()   // Ejemplo propio (SearcherWithDebounce)
```

Para ejecutar con Maven:

```bash
mvn exec:java
```

Para cambiar qué se ejecuta, descomentar el método correspondiente en `main.java`.

---

## Operadores implementados

Se implementaron los cinco operadores requeridos tanto en RxJava como en Reactor.

### `map`
Transforma cada elemento emitido aplicando una función. En el ejemplo multiplica cada número por 2.

```java
// RxJava
Observable.just(1, 2, 3, 4, 5)
    .map(item -> item * 2)
    .subscribe(System.out::println);

// Reactor
Flux.just(1, 2, 3, 4, 5)
    .map(item -> item * 2)
    .subscribe(System.out::println);
```

**Output:**
```
2
4
6
8
10
```

---

### `filter`
Filtra elementos según una condición. En el ejemplo conserva solo los números pares.

```java
// RxJava
Observable.just(1, 2, 3, 4, 5)
    .filter(item -> item % 2 == 0)
    .subscribe(System.out::println);

// Reactor
Flux.just(1, 2, 3, 4, 5)
    .filter(item -> item % 2 == 0)
    .subscribe(System.out::println);
```

**Output:**
```
2
4
```

---

### `flatMap`
Transforma cada elemento en un nuevo stream y aplana todos los resultados en una secuencia única. El orden de salida puede variar porque los streams internos se ejecutan de forma concurrente.

```java
// RxJava
Observable.just(1, 2, 3)
    .flatMap(item -> Observable.just(item * 10, item * 20))
    .subscribe(System.out::println);

// Reactor
Flux.just(1, 2, 3)
    .flatMap(item -> Flux.just(item * 10, item * 20))
    .subscribe(System.out::println);
```

**Output:**
```
10
20
20
40
30
60
```

---

### `merge`
Combina múltiples streams emitiendo los elementos en el orden en que se producen.

```java
// RxJava
Observable<Integer> observable1 = Observable.just(1, 3, 5);
Observable<Integer> observable2 = Observable.just(2, 4, 6);

Observable.merge(observable1, observable2)
    .subscribe(System.out::println);

// Reactor
Flux<Integer> flux1 = Flux.just(1, 3, 5);
Flux<Integer> flux2 = Flux.just(2, 4, 6);

Flux.merge(flux1, flux2)
    .subscribe(System.out::println);
```

**Output:**
```
1
3
5
2
4
6
```

---

### `zip`
Combina elementos de múltiples streams emparejándolos por posición.

```java
// RxJava
Observable<Integer> observable1 = Observable.just(1, 2, 3);
Observable<String>  observable2 = Observable.just("A", "B", "C");

Observable.zip(observable1, observable2, (num, letter) -> num + letter)
    .subscribe(System.out::println);

// Reactor
Flux<Integer> flux1 = Flux.just(1, 2, 3);
Flux<String>  flux2 = Flux.just("A", "B", "C");

Flux.zip(flux1, flux2, (num, letter) -> num + letter)
    .subscribe(System.out::println);
```

**Output:**
```
1A
2B
3C
```

---

## Ejemplo propio: Buscador con Debounce

**Clase:** `com.workshop.Examples.MyCustomExample.SearcherWithDebounce`

### Descripción

Simula un buscador reactivo que lee consultas desde la consola y aplica un pipeline de operadores para procesar la entrada de forma eficiente, evitando búsquedas innecesarias.

### Operadores utilizados

| Operador | Propósito en el ejemplo |
|---|---|
| `subscribeOn(Schedulers.io())` | Corre la lectura de consola en un hilo separado para no bloquear |
| `debounce(300ms)` | Espera 300ms de silencio antes de procesar, evita buscar letra por letra |
| `distinctUntilChanged()` | Ignora si el usuario envía la misma consulta dos veces seguidas |
| `map(String::trim)` | Limpia espacios al inicio y al final de la entrada |
| `filter(!isEmpty)` | Descarta entradas vacías |
| `map(String::toLowerCase)` | Normaliza la consulta a minúsculas |
| `switchMap(buscar)` | Cancela la búsqueda anterior si llega una nueva consulta |
| `observeOn(Schedulers.single())` | Imprime el resultado en el hilo principal |

### Implementación

```java
Observable<String> entradaConsola = Observable.create(emitter -> {
    Scanner scanner = new Scanner(System.in);
    while (!emitter.isDisposed()) {
        if (scanner.hasNextLine()) {
            emitter.onNext(scanner.nextLine());
        }
    }
});

entradaConsola
    .subscribeOn(Schedulers.io())
    .debounce(300, TimeUnit.MILLISECONDS)
    .distinctUntilChanged()
    .map(query -> query.trim())
    .filter(query -> !query.isEmpty())
    .map(String::toLowerCase)
    .switchMap(query -> buscar(query))
    .observeOn(Schedulers.single())
    .subscribe(
        resultado -> System.out.println("Resultado: " + resultado + "\n"),
        error     -> System.out.println("Error: " + error.getMessage() + "\n")
    );
```

El método `buscar()` simula una consulta con latencia de red:

```java
static Observable<String> buscar(String query) {
    return Observable.fromCallable(() -> {
        Thread.sleep(200); // simula latencia
        return "Resultados para: " + query;
    }).subscribeOn(Schedulers.io());
}
```

### Flujo del pipeline

```
Consola (bloqueante)
    │
    subscribeOn(io)           ← hilo separado para no bloquear
    │
    debounce(300ms)           ← espera que el usuario termine de escribir
    │
    distinctUntilChanged()    ← ignora consultas repetidas consecutivas
    │
    map(trim)                 ← limpia espacios
    │
    filter(!isEmpty)          ← descarta entradas vacías
    │
    map(toLowerCase)          ← normaliza a minúsculas
    │
    switchMap(buscar)         ← cancela búsqueda anterior, lanza nueva
    │
    observeOn(single)         ← vuelve al hilo principal
    │
    subscribe                 ← imprime el resultado
```

### Output de ejemplo

```
Running custom example...

Escribe una consulta (presiona Enter para enviar):

Pokemon
Resultado: Resultados para: pokemon

Pokemon
Pokemons
Resultado: Resultados para: pokemons

 Pokemon   
Resultado: Resultados para: pokemon

Pokemon
Pokemon
Resultado: Resultados para: pokemon
```

Comportamientos observados:
- Escribir `Pokemon` produce `pokemon` (normalización a minúsculas).
- Escribir `Pokemon` seguido de `Pokemons` rápidamente solo ejecuta la búsqueda de `pokemons` (debounce + switchMap cancelando la anterior).
- Escribir ` Pokemon   ` con espacios produce `pokemon` (trim + toLowerCase).
- Enviar `Pokemon` dos veces seguidas solo dispara una búsqueda (distinctUntilChanged).
