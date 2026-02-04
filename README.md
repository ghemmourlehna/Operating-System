🖥️ Projet Systèmes d’Exploitation – Synchronisation & Communication




📌 Description

Ce projet implémente une simulation de gestion d’affectation d’organes dans un hôpital, dans le cadre du module Systèmes d’Exploitation.

L’objectif est de mettre en pratique les concepts de communication et synchronisation des processus sous UNIX, en utilisant différents mécanismes d’IPC.

Le système simule l’interaction entre :

des donneurs d’organes,

des patients critiques et non critiques,

un chirurgien responsable des implantations.

Chaque entité est représentée par un processus, et la coordination se fait via des mécanismes de communication entre processus. 

TP2_2526 (1)

🎯 Objectifs du TP

Comprendre la synchronisation des processus

Utiliser les mécanismes IPC sous UNIX

Gérer la communication entre plusieurs processus concurrents

Simuler un système réel avec coordination des ressources

⚙️ Technologies utilisées

Langage C

Système Linux / UNIX

Compilation avec gcc

Terminal Linux

🧠 Concepts utilisés

Le projet utilise :

Mémoire partagée

Sémaphores

Tubes (pipes)

Files de messages

Gestion de processus (fork, wait, etc.)

🏗️ Processus du système

Le système contient :

Processus Donneur : génère des organes.

Processus Malade Critique : patients nécessitant des organes vitaux.

Processus Malade Non Critique : patients nécessitant des organes non vitaux.

Processus Chirurgien : coordonne la réception et l’implantation des organes.

▶️ Compilation

Exemple de compilation :

gcc *.c -o hospital -pthread

▶️ Exécution
./hospital

📟 Sortie du programme

Le programme affiche dans le terminal :

génération des organes,

enregistrement des demandes,

traitement par le chirurgien,

implantation des organes.




👩‍💻 Auteur

Projet réalisé dans le cadre du module Systèmes d’Exploitation – USTHB.
