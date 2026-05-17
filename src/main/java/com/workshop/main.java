package com.workshop;

import com.workshop.Examples.MyCustomExample.SearcherWithDebounce;

public class main {
    public static void main(String[] args) {
        // executeRxJavaExamples(); // Uncomment this line to run RxJava examples
        // executeReactorExamples(); // Uncomment this line to run Reactor examples
        executeMyCustomExample(); // Uncomment this line to run my custom example
    }

    private static void executeRxJavaExamples() {
        System.out.println("Executing RxJava examples...");

        System.out.println("\n--- Filter Operator Example ---");
        com.workshop.Examples.RxJava.FilterOperatorExample.main(null); // Call the main method of the FilterOperatorExample

        System.out.println("\n--- Map Operator Example ---");
        com.workshop.Examples.RxJava.MapOperatorExample.main(null); // Call the main method of the MapOperatorExample

        System.out.println("\n--- FlatMap Operator Example ---");
        com.workshop.Examples.RxJava.FlatMapOperatorExample.main(null); // Call the main method of the FlatMapOperatorExample
        
        System.out.println("\n--- Merge Operator Example ---");
        com.workshop.Examples.RxJava.MergeOperatorExample.main(null); // Call the main method of the MergeOperatorExample
        
        System.out.println("\n--- Zip Operator Example ---");
        com.workshop.Examples.RxJava.ZipOperatorExample.main(null); // Call the main method of the ZipOperatorExample
    }

    private static void executeReactorExamples() {
        System.out.println("Executing Reactor examples...");

        System.out.println("\n--- Filter Operator Example ---");
        com.workshop.Examples.Reactor.FilterOperatorExample.main(null); // Call the main method of the FilterOperatorExample

        System.out.println("\n--- Map Operator Example ---");
        com.workshop.Examples.Reactor.MapOperatorExample.main(null); // Call the main method of the MapOperatorExample

        System.out.println("\n--- FlatMap Operator Example ---");
        com.workshop.Examples.Reactor.FlatMapOperatorExample.main(null); // Call the main method of the FlatMapOperatorExample

        System.out.println("\n--- Merge Operator Example ---");
        com.workshop.Examples.Reactor.MergeOperatorExample.main(null); // Call the main method of the MergeOperatorExample

        System.out.println("\n--- Zip Operator Example ---");
        com.workshop.Examples.Reactor.ZipOperatorExample.main(null); // Call the main method of the ZipOperatorExample
    }

    private static void executeMyCustomExample() {
        System.out.println("Executing custom example...");
        SearcherWithDebounce.run(); // Call the method to run my custom example
    }

}
