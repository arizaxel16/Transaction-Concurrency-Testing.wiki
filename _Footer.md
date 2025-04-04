# Análisis de Concurrencia en Transferencias de Fondos

## 1. Introducción

### Problema a solucionar

Este análisis se centra en los desafíos de **concurrencia** identificados en el módulo de transferencia de fondos entre cuentas de nuestra aplicación Java.

La funcionalidad opera sobre un modelo de datos donde los saldos de las cuentas se persisten en una base de datos relacional, gestionada a través de **JPA** en un entorno **Spring Boot**.

El problema surge cuando múltiples hilos intentan realizar transferencias simultáneas que afectan a las mismas cuentas. Al no haber un control explícito de concurrencia, se presentan **condiciones de carrera** que resultan en **inconsistencias de datos**. Esto puede derivar en balances incorrectos a nivel de cuenta individual, comprometiendo la integridad del sistema.

Esta situación impulsó la necesidad de investigar e implementar mecanismos de control de concurrencia robustos. Se exploraron diversas estrategias, incluyendo bloqueos a nivel de base de datos (pesimistas y optimistas) y técnicas a nivel de aplicación, evaluando sus ventajas y desventajas en términos de correctitud, rendimiento bajo carga, riesgo de interbloqueos y distribución de la carga entre la aplicación y la base de datos.

## 2. Soluciones Propuestas

A continuación se describen los distintos enfoques evaluados para controlar la concurrencia en el módulo de transferencias:

### a. Transacción por defecto

```java
@PostMapping("/default-transaction")
public ResponseEntity<String> defaultTransaction() {
    Runnable transferTask = () -> {
        transferService.transfer(ACCOUNT_A_ID, ACCOUNT_B_ID, TRANSFER_AMOUNT);
    };
    return runConcurrentTransfers(transferTask, "Default Transaction Test");
}
