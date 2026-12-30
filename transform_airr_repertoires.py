import airr
from dateutil.parser import parse

from ak_schema import (
    Investigation,
    Participant,
    StudyArm,
    LifeEvent,
    ImmuneExposure,
    SpecimenCollection,
    Specimen,
    CellIsolationProcessing,
    PCRTarget,
    LibraryPreparationProcessing,
    AIRRSequencingData,
    AIRRSequencingAssay,
    Reference
)
from ak_schema_utils import (
    akc_id,
    akc_hash_id,
    adc_ontology,
    to_datetime,
)


def transform_airr_repertoires(repertoire_filename, container, repertoire_prefix):
    """Transform ADC repertoire metadata to AK objects.
       
       The code will handle multiple studies in a single repertoire file,
       and will merge data into an existing container, creating new objects
       only as needed. This will allow VDJbase repertoires to be merged into
       existing data from the ADC, or vice versa.
       
    Args:
        repertoire_filename (str): The path to the repertoire JSON file
        container (AIRRKnowledgeCommons): The container to populate
    Returns:
        AIRRKnowledgeCommons: Container with transformed data
    """
    print('Processing  repertoire file:', repertoire_filename)

    # Load the AIRR data
    data = airr.read_airr(repertoire_filename)
    progress_count = 0
    current_investigation = None
    subject_ids = {}
    arm_ids = {}
    sample_ids = {}
    investigations = {}

    # Pre-populate with existing investigations
    for investigation in container.investigations.values():
        investigations[investigation.archival_id] = investigation

    # loop through the repertoires in the file
    for rep in data['Repertoire']:
        #if 'P25_I1_' in rep['repertoire_id']:
        #    breakpoint()
        progress_count += 1
        print('.', end='', flush=True)
        if progress_count % 75 == 0:
            print()

        study_id = rep['study'].get('study_id')

        if not study_id:
            continue    # Don't process repertoires that have not been deposited in an archive

        # Fixes for specific issues encountered in current data
        if 'ImmuneCODE' in rep['study'].get('study_id'):
            archival_id = rep['study'].get('study_id').replace(' ', '')
        else:
            archival_id = rep['study'].get('study_id')

        if 'BioProject: ' in archival_id:
            archival_id = archival_id.replace('BioProject: ', '')

        if archival_id not in investigations:
            # convert investigation type from NCIT to OBI
            study_type = adc_ontology(rep['study']['study_type'])
            if study_type == 'NCIT:C15197': # case-control
                investigation_type = 'OBI:0003692'
            elif study_type == 'NCIT:C48202': # nested case-control
                investigation_type = 'OBI:0003695'
            elif study_type == 'NCIT:C15206': # clinical study
                investigation_type = 'OBI:0003697'
            elif study_type == 'NCIT:C15799': # cancer diagnostic study
                investigation_type = 'OBI:0003697'
            elif study_type == 'NCIT:C15273': # longitudinal
                investigation_type = 'OBI:0003694'
            elif study_type == 'NCIT:C15601': # phase II clinical trial
                investigation_type = 'OBI:0003701'
            elif study_type == 'NCIT:C16084': # observational
                investigation_type = 'OBI:0003693'
            elif study_type == 'NCIT:C63536': # generic
                investigation_type = 'OBI:0000066'
            elif study_type == 'NCIT:C93130': # animal
                investigation_type = 'OBI:0003696'
            elif study_type == 'NCIT:C48678':
                investigation_type = 'OBI:0003696'
            else:
                investigation_type = study_type

            investigation = Investigation(
                akc_id(),
                name=rep['study'].get('study_title'),
                description=rep['study'].get('study_description'),
                archival_id=archival_id,
                investigation_type=investigation_type,
                inclusion_exclusion_criteria=rep['study'].get('inclusion_exclusion_criteria'),
                release_date=to_datetime(rep['study'].get('adc_release_date')),
                update_date=to_datetime(rep['study'].get('adc_update_date'))
            )

            # documents
            if rep['study'].get('pub_ids') is not None:
                pub_list = rep['study']['pub_ids'].split(',')
                for r in pub_list:
                    ref_id = r.replace(' ', '')
                    if len(ref_id) > 0:
                        reference = Reference(
                            ref_id,
                            investigations=[investigation.akc_id])
                        container.references[reference.source_uri] = reference
                        investigation.documents.append(reference.source_uri)

            container.investigations[investigation.akc_id] = investigation

            # print('Processing study:', study_id, investigation.name)
            investigations[archival_id] = investigation
        else:
            investigation = investigations[archival_id]

        # populate pre-declared objects for this study

        investigation_id = investigation.akc_id
        if current_investigation != investigation_id:
            subject_ids = {}
            arm_ids = {}
            sample_ids = {}

            for participant_id in container['investigations'][investigation_id].participants:
                subject_ids[container['participants'][participant_id].name] = participant_id

            for arm_id in container['study_arms']:
                if container['study_arms'][arm_id].investigation == investigation_id:
                    arm_ids[container['study_arms'][arm_id].name] = arm_id

            study_life_events = [le.akc_id for le in container['life_events'].values() if le.participant in container['investigations'][investigation_id].participants]

            for sp in container['specimens'].values():
                if sp.life_event in study_life_events:
                    sample_ids[sp.name] = sp.akc_id

            current_investigation = investigation_id

        # create participant from subject data
        participant_id = subject_ids.get(rep['subject']['subject_id'])
        if participant_id:
            participant = container['participants'][participant_id]
        else:
            sub = rep['subject']
            sex = sub.get('sex')
            if sex == 'male':
                sex = 'PATO:0020001'
            elif sex == 'female':
                sex = 'PATO:0020002'
            elif sex == 'pooled':
                sex = 'PATO:0020000'
            else:
                sex = None

            participant = Participant(
                akc_id(),
                name=sub['subject_id'],
                species=adc_ontology(sub.get('species')),
                sex=sex,
                age_min=sub.get('age_min'),
                age_max=sub.get('age_max'),
                age_event=sub.get('age_event'),
                age_unit=adc_ontology(sub.get('age_unit')),
                race=sub.get('race'),
                ethnicity=sub.get('ethnicity'),
                geolocation=None
            )
            subject_ids[rep['subject']['subject_id']] = participant.akc_id
            container.participants[participant.akc_id] = participant
            investigation.participants.append(participant.akc_id)

            # transform study_group_description to StudyArm
            # transform disease diagnosis to an immune exposure/life event
            arm = None
            if sub.get('diagnosis') is not None:
                for diag in sub['diagnosis']:
                    if diag.get('study_group_description'):
                        arm_id = arm_ids.get(diag['study_group_description'])
                        if arm_id:
                            arm = container.study_arms[arm_id]
                        else:
                            arm = StudyArm(
                                akc_id(),
                                name=diag['study_group_description'],
                                investigation=investigation.akc_id
                            )
                            arm_ids[diag['study_group_description']] = arm.akc_id
                            container.study_arms[arm.akc_id] = arm
                        participant.study_arm = arm.akc_id

                    disease_diagnosis = diag.get('disease_diagnosis')
                    if disease_diagnosis and disease_diagnosis.get('id'):
                        immune_exposure = ImmuneExposure(
                            akc_id(),
                            life_event_type='OBI:0003367', # diagnosis of an organism
                            participant=participant.akc_id,
                            disease=adc_ontology(diag.get('disease_diagnosis')),
                            disease_stage=diag.get('disease_stage')
                        )
                        container.life_events[immune_exposure.akc_id] = immune_exposure
                        container.immune_exposures[immune_exposure.akc_id] = immune_exposure
                        participant.life_events.append(immune_exposure.akc_id)

            # if no study group for participant, need to add a placeholder study arm
            if arm is None:
                placeholder_name = 'placeholder study arm'
                arm_id = arm_ids.get(placeholder_name)
                if arm_id:
                    arm = container.study_arms[arm_id]
                else:
                    arm = StudyArm(
                        akc_id(),
                        name=placeholder_name,
                        investigation=investigation.akc_id
                    )
                    arm_ids[placeholder_name] = arm.akc_id
                    container.study_arms[arm.akc_id] = arm
                participant.study_arm = arm.akc_id

        # specimen processing
        for s in rep['sample']:
            sample_id = s.get('sample_id', rep['subject']['subject_id'])
            specimen_id = sample_ids.get(sample_id)
            if specimen_id:
                # n.b. as there is a 1-1 relationship from specimen to subject, if two subjects in the repertoire
                # have the same sample_id (which would probably be a data error), the sample will only be assigned 
                # to one in the akc, and the other will not have a sample linked to it
                specimen = container.specimens[specimen_id]
            else:
                specimen_collection = SpecimenCollection(
                    akc_id(),
                    participant=participant.akc_id,
                    life_event_type='OBI:0000659', # specimen collection process
                    geolocation=None,
                    t0_event=None,
                    start=s.get('collection_time_point_relative'),
                    duration=None,
                    time_unit=adc_ontology(s.get('collection_time_point_relative_unit'))
                )
                container.life_events[specimen_collection.akc_id] = specimen_collection
                container.specimen_collections[specimen_collection.akc_id] = specimen_collection
                participant.life_events.append(specimen_collection.akc_id)

                specimen = Specimen(
                    akc_id(),
                    name=sample_id,
                    life_event=specimen_collection.akc_id,
                    tissue=adc_ontology(s.get('tissue'))
                )
                sample_ids[sample_id] = specimen.akc_id
                container.specimens[specimen.akc_id] = specimen

            cell_proc = CellIsolationProcessing(
                akc_id(),
                specimen=specimen.akc_id,
                tissue_processing=s.get('tissue_processing'),
                cell_subset=adc_ontology(s.get('cell_subset')),
                cell_phenotype=s.get('cell_phenotype'),
                cell_species=adc_ontology(s.get('cell_species')),
                single_cell=s.get('single_cell'),
                cell_number=s.get('cell_number'),
                cells_per_reaction=s.get('cells_per_reaction'),
                cell_storage=s.get('cell_storage'),
                cell_quality=s.get('cell_quality'),
                cell_isolation=s.get('cell_isolation'),
                cell_processing_protocol=s.get('cell_processing_protocol')
            )
            container.specimen_processings[cell_proc.akc_id] = cell_proc

            lib_proc = LibraryPreparationProcessing(
                akc_id(),
                specimen=specimen.akc_id,
                template_class=s.get('template_class'),
                template_quality=s.get('template_quality'),
                template_amount=s.get('template_amount'),
                template_amount_unit=adc_ontology(s.get('template_amount_unit')),
                library_generation_method=s.get('library_generation_method'),
                library_generation_protocol=s.get('library_generation_protocol'),
                library_generation_kit_version=s.get('library_generation_kit_version'),
                complete_sequences=s.get('complete_sequences').strip(),
                physical_linkage=s.get('physical_linkage')
            )
            for t in s.get('pcr_target'):
                pt = PCRTarget(
                    pcr_target_locus=t.get('pcr_target_locus'), 
                    forward_pcr_primer_target_location=t.get('forward_pcr_primer_target_location'),
                    reverse_pcr_primer_target_location=t.get('reverse_pcr_primer_target_location'))
                lib_proc.pcr_target.append(pt)
            container.specimen_processings[lib_proc.akc_id] = lib_proc

            f = s['sequencing_files']
            seq_files = AIRRSequencingData(
                akc_id(),
                sequencing_data_id=f.get('sequencing_data_id'),
                file_type=f.get('file_type'),
                filename=f.get('filename'),
                read_direction=f.get('read_direction'),
                read_length=f.get('read_length'),
                paired_filename=f.get('paired_filename'),
                paired_read_direction=f.get('paired_read_direction'),
                paired_read_length=f.get('paired_read_length')
            )
            container.sequence_data[seq_files.akc_id] = seq_files

            sequencing_run_date = None
            if s.get('sequencing_run_date') is not None:
                sequencing_run_date = parse(s.get('sequencing_run_date'))

            # we keep the original repertoire_id though make it a CURIE
            # then hash it for the assay akc_id which should keep it constant across transform runs
            curie_rep_id = repertoire_prefix + ':' + rep['repertoire_id']
            assay = AIRRSequencingAssay(
                akc_hash_id(curie_rep_id),
                repertoire_id=curie_rep_id,
                specimen=specimen.akc_id,
                specimen_processing=[cell_proc.akc_id, lib_proc.akc_id],
                sequencing_run_id=s.get('sequencing_run_id'),
                sequencing_run_date=sequencing_run_date,
                sequencing_platform=s.get('sequencing_platform'),
                sequencing_kit=s.get('sequencing_kit'),
                sequencing_facility=s.get('sequencing_facility'),
                total_reads_passing_qc_filter=s.get('total_reads_passing_qc_filter'),
                sequence_files=seq_files.akc_id
            )
            container.assays[assay.akc_id] = assay

            # data processing, not implemented

    # Print final newline if we didn't just print one
    if progress_count % 75 != 0:
        print()

    return container
