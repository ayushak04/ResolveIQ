"""Temporary API-backed CSV history presentation for the connected dashboard."""
from datetime import datetime, time, timezone

import streamlit as st
from pydantic import ValidationError

from dtos.csv_history import CsvHistoryQuery, CsvRowsQuery
from services.csv_history_client import CsvHistoryClient, CsvHistoryClientError, CsvHistoryUISettings


def get_csv_client():
    try:
        return CsvHistoryClient(CsvHistoryUISettings())
    except Exception:
        raise CsvHistoryClientError('configuration') from None


def reset_csv_state(state):
    for key in list(state):
        if key.startswith('csv_'):
            del state[key]


def sync_auth_context(state, context):
    if state.get('csv_auth_context') != context:
        reset_csv_state(state)
        state['csv_auth_context'] = context


def reset_pages(state):
    for key in ('csv_history_stack','csv_selected','csv_row_stack','csv_row_context','csv_outcome'):
        state.pop(key, None)


def sync_filters(state, context):
    if state.get('csv_filter_context') != context:
        reset_pages(state)
        state['csv_filter_context'] = context


def sync_rows(state, context):
    if state.get('csv_row_context') != context:
        state['csv_row_stack'] = [0]
        state['csv_row_context'] = context


def _date(value):
    return datetime.combine(value,time.min,tzinfo=timezone.utc) if value is not None else None


def _progress(detail):
    columns = st.columns(5)
    for column, name in zip(columns,('accepted','rejected','failed','unfinished','missing')):
        value = getattr(detail,name)
        column.metric(name.title(), 'Unknown' if value is None else value)
    st.caption('Unfinished includes failed rows and missing receipts. Missing is a subset of unfinished; do not add all five counters.')
    st.caption(f'Import status: {detail.status}. Total rows: {detail.total_rows if detail.total_rows is not None else "unknown"}. Observed: {detail.observed_at.isoformat()}')


def render_csv_imports():
    st.subheader('CSV Imports')
    st.caption('Integration-scoped API results. This local development dashboard is not a tenant-secure portal.')
    client = None
    state = st.session_state
    if state.pop('csv_reset_pending',False):
        reset_csv_state(state)
    try:
        client = get_csv_client()
        sync_auth_context(state,client.context)
        status = st.selectbox('Import status',['All','registered','processing','completed','completed_with_errors','failed'],key='csv_status')
        c1,c2,c3 = st.columns(3)
        start = c1.date_input('Created from (UTC)',value=None,key='csv_from')
        end = c2.date_input('Created before (UTC, exclusive)',value=None,key='csv_to')
        direction = c3.selectbox('History order',['desc','asc'],key='csv_direction')
        sync_filters(state,(status,start,end,direction))
        query = CsvHistoryQuery(status=None if status=='All' else status,
            created_from=_date(start), created_to=_date(end),direction=direction)
        history_stack = state.setdefault('csv_history_stack',[None])
        st.button('Refresh Imports',key='csv_refresh')  # Each interaction performs fresh GETs.
        with st.spinner('Loading owned imports...'):
            page = client.history(query.model_copy(update={'cursor':history_stack[-1]}))
        prev,next_ = st.columns(2)
        if prev.button('Previous imports',disabled=len(history_stack)==1,key='csv_prev_imports'):
            history_stack.pop();state.pop('csv_selected',None);state.pop('csv_row_context',None);st.rerun()
        if next_.button('Next imports',disabled=not page.has_more,key='csv_next_imports'):
            history_stack.append(page.next_cursor);state.pop('csv_selected',None);state.pop('csv_row_context',None);st.rerun()
        if not page.items:
            for key in ('csv_selected','csv_row_stack','csv_row_context','csv_outcome'):
                state.pop(key,None)
            st.info('No imports match this integration and filters.')
            return
        st.dataframe([item.model_dump(mode='json') for item in page.items],hide_index=True,width='stretch')
        options = {item.import_id:item for item in page.items}
        if state.get('csv_selected') not in options:
            state.pop('csv_selected',None)
        selected = st.selectbox('Import',list(options),key='csv_selected',
            format_func=lambda value:f'{options[value].filename} | {value}')
        outcome = st.selectbox('Row outcome',['All','accepted','rejected','failed'],key='csv_outcome')
        sync_rows(state,(selected,outcome))
        row_stack = state.setdefault('csv_row_stack',[0])
        with st.spinner('Loading import results...'):
            detail = client.detail(selected)
            rows = client.rows(selected,CsvRowsQuery(after_row=row_stack[-1],outcome=None if outcome=='All' else outcome))
        st.text(f'Import: {detail.filename}')
        # Row response contains its own consistent progress snapshot; do not pair
        # its counts with an earlier detail response during concurrent ingestion.
        _progress(rows.progress)
        if rows.progress.last_error_code:
            st.warning(f'Import error: {rows.progress.last_error_code}')
        display=[]
        for row in rows.items:
            processing=row.processing
            analysis=processing.analysis if processing is not None else None
            display.append({'Row':row.row_number,'Outcome':row.outcome,'Ticket ID':row.ticket_id,
                'Error code':row.error_code,'Error fields':', '.join(row.error_fields),
                'Processing':processing.status if processing else None,
                'Attempts':processing.attempt_count if processing else None,
                'Processing error':processing.last_error_code if processing else None,
                'Analysis available':processing.analysis_available if processing else False,
                'Priority':analysis.priority if analysis else None,'Category':analysis.category if analysis else None,
                'Sentiment':analysis.sentiment if analysis else None,
                'Analyzed at':analysis.analyzed_at.isoformat() if analysis else None})
        if display:
            st.dataframe(display,hide_index=True,width='stretch')
        else:
            st.info('No persisted receipts match this row view. Missing receipts are represented in progress counts only.')
        prev,next_ = st.columns(2)
        if prev.button('Previous rows',disabled=len(row_stack)==1,key='csv_prev_rows'):
            row_stack.pop();st.rerun()
        if next_.button('Next rows',disabled=not rows.has_more,key='csv_next_rows'):
            row_stack.append(rows.next_after_row);st.rerun()
    except ValidationError:
        st.error('Choose a valid increasing UTC date range.')
    except CsvHistoryClientError as error:
        if error.code in {'configuration','authentication','not_found','query','protocol'}:
            # Clear cursor state now; reset instantiated widgets before the next
            # render rather than mutating their values after creation.
            for key in ('csv_history_stack','csv_row_stack','csv_row_context'):
                state.pop(key,None)
            state['csv_reset_pending'] = True
        messages={'configuration':'CSV API credentials/configuration are unavailable on the Streamlit server.',
            'authentication':'CSV API authentication is unavailable or rejected.',
            'not_found':'The selected import is unavailable for this integration.',
            'query':'The current filters or pagination are no longer valid.',
            'busy':'CSV API is busy. Refresh later.'}
        st.error(messages.get(error.code,'CSV API results are temporarily unavailable.'))
        st.button('Reset CSV View',key='csv_reset',on_click=reset_csv_state,args=(st.session_state,))
    finally:
        if client is not None:
            client.close()
