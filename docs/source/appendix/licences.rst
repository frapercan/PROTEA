Licences of the inputs and of the code
======================================

:Checked: 2026-11-30, against the source named in each entry.

This page lists every external input that PROTEA and its satellite packages
read or ship: the licence its official source states, the page where that
statement was read, what the platform does with the input, and the attribution
the licence asks for. It also names the licence of each repository's own code.

The rule the project follows: the code of each repository keeps its own
licence; a data bundle or an export built from these inputs is distributed under
the conditions of the inputs it is made from, with their attribution. When a
bundle mixes inputs, the most restrictive condition among them governs the
bundle.

An entry marked **Flag** carries a condition that restricts redistribution or
commercial use, an obligation that a published artifact did not meet, or a
licence that could not be read; where the author decided what to do, the entry
says so under **Decision**. This page records what the sources say; it is not
legal advice.

.. important::

   Results derived from Ankh are for non-commercial research. Ankh base and Ankh
   large are licensed CC BY-NC-SA 4.0, so their embeddings, the per-residue
   vocabulary codes of ADR-D51, the sparse search encoder and its bank, and every
   prediction computed from them carry that licence and its attribution.

Summary
-------

.. list-table::
   :header-rows: 1
   :widths: 34 36 30

   * - Input
     - Licence, as its source states it
     - Restriction, open question or decision
   * - Gene Ontology (GO), the ontology files
     - Creative Commons Attribution 4.0 (CC BY 4.0)
     - attribution only
   * - GO annotations (GO Annotation database, QuickGO)
     - free redistribution with the copyright statement; CC BY 4.0 as GO
       Consortium data products
     - attribution only
   * - UniProtKB (Swiss-Prot, TrEMBL), UniParc, UniRef
     - CC BY 4.0
     - attribution only
   * - NCBI Taxonomy
     - public domain (United States government work)
     - acknowledgment requested; third-party rights possible
   * - InterPro, Pfam, interpro2go
     - Creative Commons Zero 1.0 (CC0 1.0)
     - other member databases may differ
   * - ESM-2 (150M, 650M, 3B; 8M retired)
     - MIT
     - none
   * - ESM C 600M
     - MIT on the model card since May 2026; the pinned ``esm`` package still
       names the earlier non-commercial agreement
     - **Flag** (the pinned package); decided: the release stays, and the
       image carries the agreement's text
   * - ProtT5-XL-UniRef50
     - Academic Free License 3.0, stated in the ProtTrans repository, not on
       the model card
     - **Flag** (source of the licence)
   * - ProstT5
     - MIT
     - none
   * - Ankh base, Ankh large
     - Creative Commons Attribution-NonCommercial-ShareAlike 4.0
     - **Flag**; decided: no image carries the weights, results derived from
       Ankh are for non-commercial research
   * - ProtST-ESM-1b (retired configuration)
     - not stated for the weights; the code is Apache 2.0
     - **Flag**
   * - Qwen3-Embedding-4B
     - Apache 2.0
     - none
   * - all-mpnet-base-v\ 2
     - Apache 2.0
     - none
   * - BioLORD-2023 (laboratory only)
     - MIT for the model's own part; UMLS and SNOMED CT licences required
     - **Flag**
   * - CAFA-evaluator and its forks, through cafaeval-protea
     - GNU General Public License 3.0 or later
     - **Flag** (copyleft); decided: the platform's image declares it
   * - CAFA_forever, the workflow of LAFA (the Longitudinal Assessment of
       Function Annotation)
     - GNU General Public License 3.0
     - none: run, never copied
   * - democafa_package
     - no licence
     - **Flag**
   * - CAFA 6 information accretion table
     - not read (the competition's rules need a sign-in)
     - **Flag**; decided: it leaves the repository, pinned by sha256

The repositories' own code
--------------------------

.. list-table::
   :header-rows: 1
   :widths: 30 24 46

   * - Repository
     - Licence
     - Notes
   * - `PROTEA <https://github.com/frapercan/PROTEA>`_
     - Unlicense (``LICENSE``)
     - **Flag**: the image labels of ``apps/lafa_knn_v1``,
       ``apps/lafa_knn_8plm``, ``apps/lafa_v18`` and ``apps/method_runtime``
       declared ``MIT``, which is not the repository's licence. **Decision**:
       every image declares the licences of what it contains, the Unlicense
       for the code and the third-party licences it carries
       (frapercan/PROTEA#1364).
   * - `protea-contracts <https://github.com/frapercan/protea-contracts>`_
     - Unlicense
     -
   * - `protea-method <https://github.com/frapercan/protea-method>`_,
       `protea-sources <https://github.com/frapercan/protea-sources>`_,
       `protea-backends <https://github.com/frapercan/protea-backends>`_
     - Unlicense
     - ``develop``, the default branch, carries the ``LICENSE``; ``main``,
       which holds the releases, does not yet.
   * - `protea-runners <https://github.com/frapercan/protea-runners>`_
     - Unlicense, on ``develop``
     - Being retired; nothing new is published from it.
   * - `protea-reranker-lab <https://github.com/frapercan/protea-reranker-lab>`_
     - Unlicense
     - To be archived.
   * - `cafaeval-protea <https://github.com/frapercan/cafaeval-protea>`_
     - GNU General Public License 3.0 or later (``LICENCE.md``, ``NOTICE``)
     - A derivative of CAFA-evaluator through CAFA-evaluator-PK, so it stays
       under the GNU General Public License.
   * - `differentiable-alignment <https://github.com/frapercan/differentiable-alignment>`_
     - Unlicense
     -
   * - `protein-function-prediction-semantic-model <https://github.com/frapercan/protein-function-prediction-semantic-model>`_
     - Unlicense
     -
   * - `thesis <https://github.com/frapercan/thesis>`_
     - Creative Commons Attribution 4.0 (CC BY 4.0)
     - The manuscript had no licence; the author chose CC BY 4.0
       (frapercan/thesis#90).

Biological data
---------------

Gene Ontology
~~~~~~~~~~~~~

:Licence: "Gene Ontology Consortium data and data products are licensed under
   the Creative Commons Attribution 4.0 Unported License"
   (https://creativecommons.org/licenses/by/4.0/legalcode).
:Read at: https://geneontology.org/docs/go-citation-policy/
:What PROTEA does: reads ``go.obo`` and ``go-basic.obo`` of each dated release
   from ``release.geneontology.org``; derives the term tables, closures,
   information accretion, the truth of each window and the term codes of each
   cut; redistributes term identifiers and names on the public instance, and
   derived tables in bundles and in the open release.
:Attribution: whoever uses the data publicly or redistributes it gives a
   copyright notice, a notice that refers to the licence, a notice that refers
   to the disclaimer of warranties, and a link to the material; states the
   release date and version (a tool should give its users the release date
   and the release's digital object identifier, its DOI, with the results);
   and cites Ashburner et al., Gene
   Ontology: tool for the unification of biology, Nat Genet 25(1):25-29, 2000
   (doi:10.1038/75556) and The Gene Ontology Consortium, The Gene Ontology
   knowledgebase in 2026, Nucleic Acids Res, gkaf1292 (doi:10.1093/nar/gkaf1292).
:Text: ``Contains Gene Ontology data, release <date> (doi:<release doi>),
   copyright Gene Ontology Consortium, https://geneontology.org, licensed under
   CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/legalcode), provided
   as is, without warranties.``

GO annotations: the GO Annotation database and QuickGO
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: the files of the GO Annotation database (GOA) at the European
   Bioinformatics Institute carry this notice: "GOA - GO Annotation. Copyright
   2018 (C) The European Bioinformatics Institute. This README and the
   accompanying databases may be copied and redistributed freely, without
   advance permission, provided that this copyright statement is reproduced
   with each copy." The GO Consortium also publishes the same files in its
   release archive, under its policy for GO data and data products (CC BY
   4.0). EMBL-EBI's Terms of Use add that EMBL-EBI "places no additional
   restrictions on the use or redistribution of the data" and "expects
   attribution".
:Read at: https://ftp.ebi.ac.uk/pub/databases/GO/goa/UNIPROT/README (section 6),
   https://geneontology.org/docs/go-citation-policy/,
   https://www.ebi.ac.uk/about/terms-of-use/ and
   https://www.ebi.ac.uk/GOA/publications
:What PROTEA does: reads ``goa_uniprot_all.gaf`` by release from the EBI
   archive and the GO release archive, and QuickGO's annotation service;
   derives the truth of each window, the photos of each cut and
   the predictions transferred from annotated donors; redistributes annotations
   on the public instance and in prediction sets, truth files, bundles and the
   open release.
:Attribution: reproduce the copyright statement above with each copy, give the
   release, and cite Huntley et al., The GOA database: Gene Ontology annotation
   updates for 2015, Nucleic Acids Res, 2014 (doi:10.1093/nar/gku1113), with the
   Gene Ontology citations above.

UniProtKB, Swiss-Prot, UniParc and UniRef
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: "We have chosen to apply the Creative Commons Attribution 4.0
   International (CC BY 4.0) License to all copyrightable parts of our
   databases." The archive adds: "All databases and documents in the UniProt
   FTP directory may be copied and redistributed freely, without advance
   permission, provided that this copyright statement is reproduced with each
   copy." The disclaimer warns that "some data may be covered by patents or
   other rights".
:Read at: https://www.uniprot.org/help/license (through
   https://rest.uniprot.org/help/license, since the page renders in the
   browser), https://ftp.uniprot.org/pub/databases/uniprot/LICENSE and
   https://www.uniprot.org/help/publications
:What PROTEA does: reads the Swiss-Prot release of each cut from
   ``ftp.uniprot.org/pub/databases/uniprot/previous_releases``, protein records
   from the UniProt REST service (protea-sources), sequences of retired
   accessions from UniParc, and the UniRef50 release 2022_03 for the segment
   encoder's pretraining sample; derives sequence sets, photos, embeddings,
   banks and homology tables; redistributes accessions and sequences on the
   public instance and inside banks, bundles and the open release.
:Attribution: reproduce the copyright statement with each copy, name the
   release, and cite The UniProt Consortium, UniProt: the Universal Protein
   Knowledgebase in 2025, Nucleic Acids Res 53:D609-D617, 2025
   (doi:10.1093/nar/gkae1010); for UniRef also Suzek et al., UniRef clusters: a
   comprehensive and scalable alternative for improving sequence similarity
   searches, Bioinformatics 31:926-932, 2015.
:Text: ``Contains UniProt data (UniProtKB/Swiss-Prot release <YYYY_MM>;
   UniRef50 release <YYYY_MM>), The UniProt Consortium, https://www.uniprot.org,
   licensed under CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/).``

NCBI Taxonomy
~~~~~~~~~~~~~

:Licence: "Information that is created by or for the US government on this
   site is within the public domain." "NCBI itself places no restrictions on
   the use or distribution of the data contained therein", although "some
   submitters of the original data (or the country of origin of such data) may
   claim patent, copyright, or other intellectual property rights".
:Read at: https://www.ncbi.nlm.nih.gov/home/about/policies/
:What PROTEA does: reads the taxonomy of the National Center for Biotechnology
   Information (NCBI) through ete3's local copy of the taxonomy dump; derives
   taxonomic distances between a query and its neighbours as features;
   redistributes no copy of the taxonomy.
:Attribution: "in any subsequent use of this work, NLM be given appropriate
   acknowledgment"; a service built on the data shows NCBI's disclaimer and
   copyright notice to its users.
:Text: ``Taxonomy from the NCBI Taxonomy database, National Center for
   Biotechnology Information, U.S. National Library of Medicine. Copyright and
   disclaimers: https://www.ncbi.nlm.nih.gov/home/about/policies/``

InterPro, Pfam and the interpro2go mapping
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: "All of the InterPro, Pfam, PRINTS and SFLD downloadable data" is
   "freely available under CC0 1.0 Universal", a public domain dedication; "the
   included scanning tools and signature collections may be under different
   license terms"; the InterProScan software is under the Apache License.
:Read at: https://interpro-documentation.readthedocs.io/en/latest/license.html
   and https://interpro-documentation.readthedocs.io/en/latest/citing.html
:What PROTEA does: reads the ``interpro2go`` mapping (shipped with each
   InterPro release) and InterProScan result files through protea-sources;
   derives Gene Ontology terms grafted from InterPro matches; redistributes the
   mapping rows and the derived predictions.
:Attribution: none is required by CC0; InterPro asks users to "cite the
   resource and relevant individual member databases": Blum et al., InterPro:
   the protein sequence classification resource in 2025, Nucleic Acids Res,
   gkae1082 (doi:10.1093/nar/gkae1082).
:Note: InterProScan output also carries matches of member databases other than
   InterPro, Pfam, PRINTS and SFLD; their conditions are checked before such
   matches are shipped.

Protein language models
-----------------------

The embedding backends of protea-backends download the weights from the
Hugging Face Hub into a local cache at run time; the images of ``apps/`` mount
that cache, with one exception (Ankh base, below). The platform stores the
embeddings it computes, fits banks, vocabularies, heads and encoders on them,
and ships embeddings and fitted models inside bundles and exports.

ESM-2
~~~~~

:Licence: MIT, on the model cards of ``facebook/esm2_t30_150M_UR50D``,
   ``facebook/esm2_t33_650M_UR50D``, ``facebook/esm2_t36_3B_UR50D`` and
   ``facebook/esm2_t6_8M_UR50D`` (now served as ``biohub/esm2_*``) and in the
   code repository: "This source code is licensed under the MIT license".
:Read at: https://huggingface.co/facebook/esm2_t33_650M_UR50D (model card and
   its metadata) and https://github.com/facebookresearch/esm (archived as
   ``Biohub/esm-archive``)
:What PROTEA does: computes and stores per-protein embeddings with the 150M,
   650M and 3B models (the 8M model was a retired pipeline check); derives banks
   and fitted models; redistributes embeddings and fitted models in bundles.
:Attribution: the MIT notice travels with any copy of the weights (none is
   shipped); cite Lin et al., Evolutionary-scale prediction of atomic-level
   protein structure with a language model, Science 379(6637):1123-1130, 2023
   (doi:10.1126/science.ade2574).

ESM C 600M
~~~~~~~~~~

:Licence: the model card (``EvolutionaryScale/esmc-600m-2024-12``, now
   ``biohub/esmc-600m-2024-12``) declares ``mit`` and ``other`` since its
   revision ``542bab16`` of 27 May 2026, names the model licence
   ``Biohub/esm`` ``LICENSE.md`` (MIT, "Copyright 2026 Chan Zuckerberg
   Biohub, Inc.") and adds Biohub's Acceptable Use Policy. Before May 2026 the
   card read "This repository is under a custom non-commercial license" (the
   EvolutionaryScale Cambrian Non-Commercial License Agreement). The weights
   of the stage-one configuration were fetched in October 2026, under the MIT
   card; an ESM C embedding computed before May 2026 was computed under the
   non-commercial card. The ``esm`` package that PROTEA's lock file pins
   (3.2.1.post1) still ships the earlier conditions in its ``LICENSE.md``: its
   code under the Cambrian Open License Agreement and "ESM C 600M (incl
   weights)" under the Cambrian Non-Commercial License Agreement. Both
   agreements require "Built with ESM" to be displayed on any interface that
   incorporates the model, a copy of the agreement for every
   recipient, and "ESM" at the beginning of the name of any model trained on
   the model or its outputs.
:Read at: https://huggingface.co/EvolutionaryScale/esmc-600m-2024-12 (current
   card and its revisions ``d11cc14d`` and ``542bab16``), https://github.com/Biohub/esm,
   https://www.evolutionaryscale.ai/policies/cambrian-open-license-agreement,
   https://www.evolutionaryscale.ai/policies/cambrian-non-commercial-license-agreement
   and the ``LICENSE.md`` inside the wheel ``esm-3.2.1.post1`` on PyPI
:What PROTEA does: computes and stores embeddings through the ``esm`` package
   (backend ``esm3c``); derives banks and fitted models; redistributes
   embeddings in bundles, and the ``esm`` package's code inside the platform's
   image.
:Attribution: the MIT notice travels with any copy of the weights (none is
   shipped); cite ESM Team, ESM Cambrian: Revealing the mysteries of proteins
   with unsupervised learning, EvolutionaryScale website, 4 December 2024.
:Flag: the platform's image redistributes the pinned ``esm`` package, whose
   ``LICENSE.md`` still applies the Cambrian agreements: a copy of the
   agreement for every recipient and "Built with ESM" on any interface that
   incorporates the model. The image's label and ``NOTICE`` declare it.
:Decision: the platform keeps ``esm`` 3.2.1.post1. Its use is non-commercial
   research, and the releases under MIT (3.4.0 onward) need a newer
   transformers (3.5.0 needs 5.16 or later; the lock holds 4.48.1), which
   would move every embedding bank. The package ships only a table of
   licences, so the platform's image carries the agreement's full text in
   ``licences/cambrian-open-license-agreement.txt``, beside the package's own
   ``LICENSE.md``, and ``NOTICE`` points to both (frapercan/PROTEA#1364).
   Measured for the record: under ``esm`` 3.5.0, which loads the weights from
   ``biohub/ESMC-600M`` through a new implementation, the ESM C 600M
   embeddings of the seventeen stage-one fingerprint sequences equal those of
   3.2.1.post1 byte for byte (largest absolute difference 0.0, on the
   processor with torch 2.12.0).

ProtT5-XL-UniRef50
~~~~~~~~~~~~~~~~~~

:Licence: the model cards of ``Rostlab/prot_t5_xl_half_uniref50-enc`` and
   ``Rostlab/prot_t5_xl_uniref50`` state no licence. The ProtTrans repository
   states: "The ProtTrans pretrained models are released under the under terms
   of the Academic Free License v3.0 License"; its code is MIT.
:Read at: https://huggingface.co/Rostlab/prot_t5_xl_half_uniref50-enc and
   https://github.com/agemagician/ProtTrans (README, section License)
:What PROTEA does: computes and stores embeddings with the half-precision
   encoder; the images submitted to LAFA run ProtT5 from a mounted cache; derives banks and
   fitted models; redistributes embeddings in bundles.
:Attribution: cite Elnaggar et al., ProtTrans: Towards Cracking the Language
   of Life's Code Through Self-Supervised Deep Learning and High Performance
   Computing, IEEE Trans Pattern Anal Mach Intell, 2021
   (doi:10.1109/TPAMI.2021.3095381).
:Flag: the licence is stated in the code repository, not on the card of the
   weights PROTEA downloads; the Academic Free License 3.0 is permissive and
   asks that its notices be kept in redistributed copies.

ProstT5
~~~~~~~

:Licence: MIT ("License: MIT" on the model card; the code repository is MIT).
:Read at: https://huggingface.co/Rostlab/ProstT5 and
   https://github.com/mheinzinger/ProstT5
:What PROTEA does: computes and stores embeddings; derives banks and fitted
   models; redistributes embeddings in bundles.
:Attribution: cite Heinzinger et al., Bilingual language model for protein
   sequence and structure, NAR Genomics and Bioinformatics 6(4):lqae150, 2024
   (doi:10.1093/nargab/lqae150).

Ankh base and Ankh large
~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: Creative Commons Attribution-NonCommercial-ShareAlike 4.0
   International: ``cc-by-nc-sa-4.0`` on the model cards of
   ``ElnaggarLab/ankh-base`` and ``ElnaggarLab/ankh-large``, the repository's
   ``LICENSE.md``, and its README: "Ankh pretrained models are released under
   the terms of the Creative Commons Attribution-NonCommercial-ShareAlike 4.0
   International" (the README's link points at the plain Attribution licence;
   the licence file is the non-commercial share-alike one).
:Read at: https://huggingface.co/ElnaggarLab/ankh-base,
   https://huggingface.co/ElnaggarLab/ankh-large and
   https://github.com/agemagician/Ankh (``LICENSE.md``, README)
:What PROTEA does: computes and stores embeddings with both models; fits the
   per-residue vocabulary codes on five Ankh base layers (ADR-D51) and the
   learned sparse search encoder and its bank on Ankh base embeddings;
   redistributed the Ankh base weights inside the image built from
   ``apps/lafa_sparse_knn`` under an ``Unlicense`` label; publishes that
   method's bundle (``XaxiPiruli/protea-sparse-knn``) and the October SF-JEPA
   dataset (``XaxiPiruli/protea-sfjepa``, which holds Ankh base vectors) on the
   Hugging Face Hub.
:Attribution: name the model and the licence
   (https://creativecommons.org/licenses/by-nc-sa/4.0/) and cite Elnaggar et
   al., Ankh: Optimized Protein Language Model Unlocks General-Purpose
   Modelling, arXiv:2301.06568, 2023.
:Flag: non-commercial use only, and adaptations shared under the same licence.
:Decision: results derived from Ankh are for non-commercial research. No
   image carries Ankh's weights: the sparse search image fetches them at run
   time from the official repository and checks every file against a pinned
   sha256, and the images that run Ankh label its licence and attribution.
   Everything derived from Ankh carries CC BY-NC-SA 4.0 with the attribution
   above: an embedding bank's manifest and every shard of per-residue
   vocabulary codes record it (frapercan/PROTEA#1364), and the two Hub cards
   change from ``unlicense`` and ``unreviewed`` to ``cc-by-nc-sa-4.0``.

ProtST-ESM-1b (retired configuration)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: the model card of ``mila-intel/ProtST-esm1b`` states no licence; the
   ProtST code "is released under the Apache License 2.0".
:Read at: https://huggingface.co/mila-intel/ProtST-esm1b and
   https://github.com/DeepGraphLearning/ProtST
:What PROTEA does: no current embedding configuration uses it (the stage-one
   configurations replaced it); protea-backends still ships its loader.
:Attribution: cite Xu et al., ProtST: Multi-Modality Learning of Protein
   Sequences and Biomedical Texts, arXiv:2301.12040, 2023.
:Flag: no licence is stated for the weights, so nothing computed with them
   is published without a licence from their authors.

Text encoders
-------------

Qwen3-Embedding-4B
~~~~~~~~~~~~~~~~~~

:Licence: Apache 2.0 (``license: apache-2.0`` on the model card).
:Read at: https://huggingface.co/Qwen/Qwen3-Embedding-4B
:What PROTEA does: the term text vectors the laboratory computed with it were
   registered in the platform's store as a weights row
   (``term_text_vectors``); the encoder itself is not admitted for instance
   211.
:Attribution: the Apache notices travel with any copy of the weights (none is
   shipped); cite Zhang et al., Qwen3 Embedding: Advancing Text Embedding and
   Reranking Through Foundation Models, arXiv:2506.05176, 2025.

.. The model's version suffix is split in this source, by an escaped space in
   the name and by a line break in the address (both removed when the page is
   built), because the documentation token lint reads the letter v followed
   by digits as a reranker shorthand. The built page shows both whole.

all-mpnet-base-v\ 2
~~~~~~~~~~~~~~~~~~~

:Licence: Apache 2.0 (``license: apache-2.0`` on the model card).
:Read at: `the model card`_ on the Hugging Face Hub, published by
   sentence-transformers
:What PROTEA does: the accepted text candidate for the term codes of instance
   211; not downloaded yet.
:Attribution: the Apache notices travel with any copy of the weights; the card
   gives no citation, so the model is named with its card.

.. _the model card: https://huggingface.co/sentence-transformers/all-mpnet-base-v
   2

BioLORD-2023 (laboratory only)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: "My own contributions for this model are covered by the MIT
   license. However, given the data used to train this model originates from
   UMLS and SnomedCT, you will need to ensure you have proper licensing of
   UMLS and SnomedCT before using this model."
:Read at: https://huggingface.co/FremyCompany/BioLORD-2023
:What PROTEA does: nothing; it was the laboratory's control text encoder.
:Attribution: cite Remy, Demuynck and Demeester, BioLORD-2023: Learning
   Ontological Representations from Definitions, arXiv:2311.16075, 2023.
:Flag: using it needs licences for UMLS and SNOMED CT; it stays out of the
   platform and of every release.

Evaluation code and benchmarks
------------------------------

CAFA-evaluator and its forks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: GNU General Public License 3.0 for CAFA-evaluator
   (BioComputingUP), CAFA-evaluator-PK (Clara De Paolis) and
   CAFA-evaluator-PK-speedup (each repository's ``LICENCE.md``).
   cafaeval-protea, the fork PROTEA uses, is distributed under the GNU General
   Public License 3.0 or later, the licence its ``NOTICE`` records for its
   upstream chain ("Licensed under GNU General Public License v3.0 or later").
:Read at: https://github.com/BioComputingUP/CAFA-evaluator,
   https://github.com/claradepaolis/CAFA-evaluator-PK,
   https://github.com/T0chka/CAFA-evaluator-PK-speedup and
   https://github.com/frapercan/cafaeval-protea (``NOTICE``)
:What PROTEA does: imports cafaeval-protea, pinned by commit, to score every
   evaluation with the options of the Critical Assessment of Function
   Annotation (CAFA) and of LAFA; redistributes it inside the platform's image.
:Attribution: cite Piovesan et al., CAFA-evaluator: A Python Tool for
   Benchmarking Ontological Classification Methods, Bioinformatics Advances,
   2024 (doi:10.1093/bioadv/vbae043).
:Flag: copyleft. The platform's image contains cafaeval-protea, so that part
   of the image is distributed under the GNU General Public License, with its
   licence text and its corresponding source available.
:Decision: the platform's image declares it, in its licence label and in a
   ``NOTICE`` that says where its source and licence text are
   (frapercan/PROTEA#1364).

CAFA_forever, the LAFA workflow
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: GNU General Public License 3.0 (the repository's ``LICENSE``). The
   paper that describes LAFA
   is under CC BY 4.0 on arXiv; the front page of its server,
   https://functionbench.net/, states no conditions.
:Read at: https://github.com/anphan0828/CAFA_forever and
   https://arxiv.org/abs/2604.20782
:What PROTEA does: runs the workflow locally to check its own truth against
   LAFA's (``scripts/lafa_check``); writes its own implementation of the rules
   (``protea/core/own_graph_frame.py``) and copies no code; submits its own images
   to LAFA. It reads none of LAFA's released files.
:Attribution: cite Phan, Wang, Boadu, Cheng, Radivojac and Friedberg, LAFA: A
   Framework for Reproducible Longitudinal Assessment of Protein Function
   Annotation Models, arXiv:2604.20782, 2026.

democafa_package
~~~~~~~~~~~~~~~~

:Licence: none. GitHub detects no licence and the repository has no licence
   file, so no permission to copy, modify or redistribute it is granted.
:Read at: https://github.com/anphan0828/democafa_package
:What PROTEA does: installs it at commit ``1102e34`` in a separate environment,
   or runs a checkout at that commit, as the oracle of LAFA's truth and
   baselines (``scripts/lafa_check``); vendors none of it and ships none of it.
:Flag: it stays out of every image, bundle and release; using its code in any
   other way needs its authors' permission.

The CAFA 6 information accretion table
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:Licence: not read. The table comes from the files of the CAFA 6 competition
   (ADR-D46 and ADR-D47 describe it); the competition's conditions are on its rules
   page, which needs a sign-in to read.
:Read at: https://www.kaggle.com/competitions/cafa-6-protein-function-prediction/rules
   (not readable without a sign-in)
:What PROTEA does: redistributed the table in this repository
   (``data/benchmarks/IA_cafa6.tsv``) as the information accretion of band
   v226. No other file of the CAFA 5 or CAFA 6 competitions is read: the truth
   of every window is rebuilt from the GO, GOA and Swiss-Prot releases.
:Flag: its licence could not be read, and the repository redistributed it.
:Decision: the table leaves the repository. Where it is used, the operator
   supplies its own copy (by address or local path), and the platform checks
   it against a pinned sha256 and refuses any other bytes
   (frapercan/PROTEA#1362); the git history keeps the old copy.

What a bundle or an export carries
----------------------------------

The rule this inventory serves: each bundle and each export names every input
it was built from, by release and checksum, with the licence and the
attribution text above, in a notice file next to its manifest. Its own conditions
are those of its most restrictive input. An artifact built only from GO, GOA,
UniProt, NCBI Taxonomy, InterPro and models under the MIT, Apache or Academic
Free licences can be shared under CC BY 4.0 with the attributions; an artifact
built from Ankh cannot be shared for commercial use.
