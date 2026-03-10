# CHORD in MPI

Metoda aleasă este CHORD static cu finger table, implementată în MPI. Nodurile formează un inel static, iar fiecare nod cunoaște doar succesorul său și propriul finger table pentru rutarea logaritmică a cheilor. Lookup-ul unei chei se face distribuit, prin trimiterea mesajelor către nodul care se apropie cel mai rapid de cheia căutată

build_finger_table():
Construiește finger table-ul pentru nodul curent (self). Pentru fiecare poziție i din tabel, calculează start = (self.id + 2^i) mod 2^m. Găsește succesorul node pentru start folosind lista sorted_ids. Salvează start și node în self.finger[i].

closest_preceding_finger(int key):
Returnează finger-ul cel mai apropiat de cheia căutată, dar strict mai mic decât key. Parcurge finger table-ul de la capăt spre început. Dacă un finger este în intervalul (self.id, key), îl returnează. Dacă niciun finger nu se potrivește, returnează succesorul nodului curent (self.successor).

handle_lookup_request(LookupMsg *msg):
Procesează un mesaj de tip lookup primit de la alt nod. Pași: 1. Adaugă self.id în msg->path. 2. Dacă succesorul este responsabil pentru cheia msg->key, adaugă succesorul în path și trimite TAG_LOOKUP_REP către inițiator. 3. Altfel, determină următorul nod folosind closest_preceding_finger(msg->key) și trimite TAG_LOOKUP_REQ către acesta.

Inițierea lookup-urilor locale:
Pentru fiecare cheie de căutat în fișierul de input, creează un mesaj LookupMsg cu initiator_id = self.id, key = cheie, path_len = 0. Trimite mesajul către propriul rank folosind MPI_Send cu tag TAG_LOOKUP_REQ.

TO-DO 5: Service-loop distribuit
Nodul rulează un loop în care: 1. Primește mesaje cu MPI_Recv (orice sursă și orice tag). 2. Procesează mesajele: TAG_LOOKUP_REQ → handle_lookup_request(), TAG_LOOKUP_REP → afișează path-ul și incrementează contorul de lookups finalizate, TAG_DONE → contor pentru noduri care au terminat toate lookups. 3. Când toate lookups locale sunt terminate, trimite TAG_DONE către toate nodurile. 4. Loop-ul se oprește când toate nodurile au trimis TAG_DONE.

(Liniile de debug ajuta la detectarea erorilor in cazul reabordarii)
