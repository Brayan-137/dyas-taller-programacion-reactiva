package com.workshop.Examples.MyCustomExample;

import io.reactivex.Observable;
import io.reactivex.schedulers.Schedulers;
import java.util.Scanner;
import java.util.concurrent.TimeUnit;

public class SearcherWithDebounce {
    public static void run() {
        System.out.println("Running custom example...");

        System.out.println("\nEscribe una consulta (presiona Enter para enviar):\n");
        
        // Crear un Observable que emite líneas de texto desde la consola
        Observable<String> entradaConsola = Observable.create(emitter -> {
        Scanner scanner = new Scanner(System.in);
            try {
                while (!emitter.isDisposed()) {   // mientras haya suscriptores
                    if (scanner.hasNextLine()) {
                        String linea = scanner.nextLine();
                        emitter.onNext(linea);    // emite cada línea
                    }
                }
            } catch (Exception e) {
                emitter.onError(e);
            }
        });

        // Procesar la entrada con debounce para evitar búsquedas excesivas
        entradaConsola
            .subscribeOn(Schedulers.io())
            .debounce(300, TimeUnit.MILLISECONDS)   // espera silencio de 300ms
            .distinctUntilChanged()                  // ignora repetidos
            .map(query -> query.trim())                // limpia espacios
            .filter(query -> !query.isEmpty())          // ignora entradas vacías
            .map(String::toLowerCase)                   // normaliza a minúsculas
            .switchMap(query -> buscar(query))       // cancela búsqueda anterior
            .observeOn(Schedulers.single())          // resultado en hilo principal
            .subscribe(
                resultado -> System.out.println("Resultado: " + resultado + "\n"),
                error     -> System.out.println("Error: " + error.getMessage() + "\n")
            );

        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Interrupted: " + e.getMessage());
        }
    }

    static Observable<String> buscar(String query) {
        return Observable.fromCallable(() -> {
            Thread.sleep(200); // simula latencia de red o DB
            return "Resultados para: " + query;
        }).subscribeOn(Schedulers.io());
    }
}
