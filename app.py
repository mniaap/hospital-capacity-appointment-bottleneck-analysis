from pathlib import Path
import json
import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import text
from config.settings import DB_URL, REPORT_DIR, RAW_DIR, PROCESSED_DIR
from database.db import make_engine
from pipeline.run_pipeline import run_pipeline
from analytics.appointments import appointment_metrics, appointment_summary
from analytics.doctor_utilization import doctor_utilization
from analytics.bottleneck_detection import detect_bottlenecks
from reports.export import operational_summary
from dashboard.data import read_table
from analytics.admissions import admission_trends
from analytics.department_analysis import department_performance

st.set_page_config(page_title='Hospital Operations | DVEL',page_icon='🏥',layout='wide')
st.markdown('''<style>.block-container{padding-top:1.5rem;max-width:1500px}.metric-card{padding:1rem;border:1px solid #dce4ec;border-radius:14px;background:linear-gradient(135deg,#fff,#f4f8fb)}h1,h2{letter-spacing:-.03em}</style>''',unsafe_allow_html=True)
st.title('Hospital Capacity & Appointment Bottleneck Analysis')
st.caption('Operational analytics for management review · Synthetic, privacy-conscious dataset · Not a clinical decision tool')
engine=make_engine(DB_URL)

def table(name):
    return read_table(engine,name)

deps=table('departments'); docs=table('doctors'); apps=table('appointments'); adm=table('admissions'); beds=table('bed_capacity'); daily=table('daily_department_metrics')
if apps.empty:
    st.warning('No database records found. Generate data and run the ETL pipeline first.')
    if st.button('Generate synthetic data and run pipeline'):
        from scripts.generate_data import generate
        generate(RAW_DIR); run_pipeline(); st.rerun()
    st.stop()
apps=appointment_metrics(apps)
page=st.sidebar.radio('Workspace',['Executive Overview','Appointment Analytics','Bed Capacity & Admissions','Department & Doctor Performance','Bottleneck Analysis','Data Explorer','Data Quality & Pipeline'])
if page in ['Appointment Analytics','Data Explorer']:
    dates=pd.to_datetime(apps.appointment_date); lo,hi=st.sidebar.date_input('Appointment date range',(dates.min().date(),dates.max().date()))
    apps=apps[dates.between(pd.Timestamp(lo),pd.Timestamp(hi))]
    if not deps.empty:
        chosen=st.sidebar.multiselect('Department',deps.department_name.tolist())
        if chosen: apps=apps[apps.department_id.isin(deps[deps.department_name.isin(chosen)].department_id)]
    choices=sorted(apps.appointment_status.dropna().unique()); status=st.sidebar.multiselect('Status',choices,default=choices)
    apps=apps[apps.appointment_status.isin(status)]
    doctor_ids=st.sidebar.multiselect('Doctor',sorted(apps.doctor_id.unique()))
    if doctor_ids: apps=apps[apps.doctor_id.isin(doctor_ids)]
if page=='Executive Overview':
    m=appointment_summary(apps); ncol=6; cols=st.columns(ncol)
    metrics=[('Appointments',f"{m['total_appointments']:,}"),('Avg delay',f"{m['average_delay_minutes'] or 0:.1f} min"),('Bed occupancy',f"{daily.occupancy_pct.mean() if len(daily) else 0:.1f}%"),('Doctor utilization',f"{doctor_utilization(table('appointments'),docs).utilization_pct.mean() if len(docs) else 0:.1f}%"),('Cancellation',f"{m['cancellation_rate']:.1f}%"),('No-show',f"{m['no_show_rate']:.1f}%")]
    for c,(label,val) in zip(cols,metrics):c.metric(label,val)
    c1,c2=st.columns(2)
    trend=apps.groupby('appointment_date').size().reset_index(name='Appointments'); c1.plotly_chart(px.line(trend,x='appointment_date',y='Appointments',title='Appointment volume over time'),width='stretch')
    bydept=apps.merge(deps,on='department_id').groupby('department_name').size().reset_index(name='Appointments'); c2.plotly_chart(px.bar(bydept,x='department_name',y='Appointments',title='Department performance',color='Appointments'),width='stretch')
    if len(daily):st.plotly_chart(px.line(daily.groupby('date',as_index=False).occupancy_pct.mean(),x='date',y='occupancy_pct',title='Historical bed occupancy (%)'),width='stretch')
    overview_dept=appointment_metrics(apps.merge(deps,on='department_id',how='left')).groupby('department_name').agg(average_delay_minutes=('delay_minutes','mean')).reset_index()
    if len(daily): overview_dept=overview_dept.merge(daily.groupby('department_id').occupancy_pct.mean().reset_index().merge(deps,on='department_id')[['department_name','occupancy_pct']],on='department_name',how='left')
    overview_flags=detect_bottlenecks(overview_dept)
    st.metric('Departments above operational thresholds',overview_flags.department_name.nunique() if len(overview_flags) else 0)
    st.info('Bottleneck indicators are configurable operational signals for management review, not clinical assessments.')
    summary_text=operational_summary(appointment_metrics(apps),deps,pd.DataFrame())
    st.download_button('Download operational summary',summary_text,'operational_summary.txt','text/plain')
elif page=='Appointment Analytics':
    st.subheader('Appointment analytics'); c1,c2=st.columns(2)
    dept=apps.merge(deps,on='department_id',how='left'); c1.plotly_chart(px.box(dept.dropna(subset=['delay_minutes']),x='department_name',y='delay_minutes',title='Delay distribution by department'),width='stretch')
    c2.plotly_chart(px.histogram(apps.dropna(subset=['delay_minutes']),x='delay_minutes',nbins=40,title='Completed appointment delay (minutes)'),width='stretch')
    st.plotly_chart(px.histogram(apps,x='scheduled_time',color='appointment_status',title='Scheduled appointment times'),width='stretch')
    c3,c4=st.columns(2)
    c3.plotly_chart(px.pie(apps,names='appointment_status',title='Appointment status distribution'),width='stretch')
    timed=apps.dropna(subset=['delay_minutes']).copy()
    if len(timed): c4.plotly_chart(px.scatter(timed,x='scheduled_time',y='actual_start_time',color='delay_minutes',title='Scheduled versus actual starts',hover_data=['department_id','doctor_id']),width='stretch')
    peak=apps.assign(hour=apps.scheduled_time.astype(str).str[:2]).groupby('hour').size().reset_index(name='appointments')
    st.plotly_chart(px.bar(peak,x='hour',y='appointments',title='Peak appointment hours'),width='stretch')
    st.plotly_chart(px.histogram(apps,x='doctor_id',color='appointment_status',title='Doctor appointment performance'),width='stretch')
    st.download_button('Download filtered appointments CSV',apps.drop(columns=['patient_id'],errors='ignore').to_csv(index=False),'filtered_appointments.csv','text/csv')
elif page=='Bed Capacity & Admissions':
    report_date=st.date_input('Reporting date',value=pd.to_datetime(apps.appointment_date).max().date()); d=pd.to_datetime(adm.admission_date,errors='coerce'); dis=pd.to_datetime(adm.discharge_date,errors='coerce'); occupied=adm[(d<=pd.Timestamp(report_date))&(dis.isna()|(dis>pd.Timestamp(report_date)))].bed_id.nunique(); total=beds.bed_id.nunique()
    a,b,c,dcol=st.columns(4); a.metric('Total bed inventory',total); b.metric('Occupied beds',occupied); c.metric('Available beds',max(total-occupied,0)); dcol.metric('Occupancy',f'{occupied/total*100 if total else 0:.1f}%')
    if len(daily):st.plotly_chart(px.line(daily.groupby('date',as_index=False).occupancy_pct.mean(),x='date',y='occupancy_pct',title='Historical occupancy trend'),width='stretch')
    if len(daily):st.plotly_chart(px.bar(daily.merge(deps,on='department_id').groupby('department_name',as_index=False).occupancy_pct.mean(),x='department_name',y='occupancy_pct',title='Average occupancy by department'),width='stretch')
    if len(adm):
        adm['admission_date']=pd.to_datetime(adm.admission_date); adm['discharge_date']=pd.to_datetime(adm.discharge_date)
        in_trend=adm.dropna(subset=['admission_date']).groupby('admission_date').size().rename('Admissions'); out_trend=adm.dropna(subset=['discharge_date']).groupby('discharge_date').size().rename('Discharges')
        flow=pd.concat([in_trend,out_trend],axis=1).fillna(0).rename_axis('date').reset_index()
        st.plotly_chart(px.line(flow,x='date',y=['Admissions','Discharges'],title='Daily admissions and discharges'),width='stretch')
        _,mean_los=admission_trends(adm); st.metric('Average length of stay',f'{mean_los:.2f} days' if mean_los is not None else 'N/A')
        st.plotly_chart(px.bar(adm.groupby('department_id',as_index=False).size().merge(deps,on='department_id'),x='department_name',y='size',title='Admissions by department'),width='stretch')
    st.caption('Convention: occupied on admission date; bed released at start of discharge date. Historical occupancy is reconstructed from stays.')
elif page=='Department & Doctor Performance':
    st.subheader('Department and roster capacity'); utilization=doctor_utilization(table('appointments'),docs); st.plotly_chart(px.bar(utilization,x='doctor_name',y='utilization_pct',color='utilization_pct',title='Completed appointments / roster appointment capacity (%)'),width='stretch'); st.dataframe(utilization,width='stretch')
    perf=department_performance(table('appointments'),deps,adm,daily); st.dataframe(perf,width='stretch'); st.download_button('Download department performance CSV',perf.to_csv(index=False),'department_performance.csv','text/csv')
elif page=='Bottleneck Analysis':
    dept=apps.merge(deps,on='department_id',how='left'); dept=appointment_metrics(dept).groupby('department_name').agg(average_delay_minutes=('delay_minutes','mean')).reset_index()
    if len(daily): occ=daily.groupby('department_id').occupancy_pct.mean().reset_index().merge(deps,on='department_id'); dept=dept.merge(occ[['department_name','occupancy_pct']],on='department_name',how='left')
    raw_apps=table('appointments'); doc_metrics=doctor_utilization(raw_apps,docs)
    daily_admissions=adm.assign(date=pd.to_datetime(adm.admission_date)).groupby('date').size().rename('admissions').reset_index()
    flags=detect_bottlenecks(dept,delay_threshold=st.sidebar.number_input('Delay threshold (minutes)',value=30),occupancy_threshold=st.sidebar.number_input('Occupancy threshold (%)',value=85),admission_threshold=st.sidebar.number_input('Daily admission threshold',value=20),doctor_metrics=doc_metrics,utilization_threshold=st.sidebar.number_input('Doctor capacity threshold (%)',value=90),admission_daily=daily_admissions,department_lookup=deps.set_index('department_id').department_name.to_dict())
    st.dataframe(flags,width='stretch'); st.download_button('Download bottleneck report',flags.to_csv(index=False),'bottlenecks.csv','text/csv')
    if len(flags):
        selected=st.selectbox('Inspect supporting records',flags.index,format_func=lambda i:f"{flags.loc[i,'period']} · {flags.loc[i,'department_name']} · {flags.loc[i,'metric']}")
        finding=flags.loc[selected]
        if finding.affected_doctor:
            st.dataframe(raw_apps[raw_apps.doctor_id.eq(finding.affected_doctor)].drop(columns=['patient_id'],errors='ignore'),width='stretch')
        elif finding.metric=='Daily admissions':
            date=pd.to_datetime(finding.period).date(); st.dataframe(adm[pd.to_datetime(adm.admission_date).dt.date.eq(date)].drop(columns=['patient_id'],errors='ignore'),width='stretch')
        elif finding.department_name in deps.department_name.tolist():
            target_id=deps.loc[deps.department_name.eq(finding.department_name),'department_id'].iloc[0]; st.dataframe(raw_apps[raw_apps.department_id.eq(target_id)].drop(columns=['patient_id'],errors='ignore'),width='stretch')
    st.caption('Threshold flags are operational indicators requiring management review.')
elif page=='Data Explorer':
    tab=st.selectbox('Dataset',['appointments','doctors','departments','admissions','bed_capacity']); data=table(tab).drop(columns=['patient_id'],errors='ignore'); search=st.text_input('Search visible records');
    if search: data=data[data.astype(str).apply(lambda c:c.str.contains(search,case=False,na=False)).any(axis=1)]
    page_size=st.selectbox('Rows per page',[25,50,100],index=1); pages=max(1,(len(data)+page_size-1)//page_size); page_number=st.number_input('Page',min_value=1,max_value=pages,value=1,step=1)
    start=(page_number-1)*page_size; st.caption(f'{len(data):,} matching records · page {page_number} of {pages}')
    st.dataframe(data.iloc[start:start+page_size],width='stretch',height=560); st.download_button('Download current filtered table CSV',data.to_csv(index=False),f'{tab}.csv','text/csv')
elif page=='Data Quality & Pipeline':
    report_path=Path(REPORT_DIR)/'data_quality_report.json'; run=table('pipeline_runs'); st.subheader('Pipeline status')
    if len(run):st.dataframe(run.sort_values('started_at',ascending=False).head(10),width='stretch')
    if report_path.exists():
        report=json.loads(report_path.read_text()); st.json(report); st.download_button('Download data quality report',report_path.read_bytes(),'data_quality_report.json','application/json')
    if st.button('Rerun Pandas pipeline'):
        with st.spinner('Running deterministic ETL...'):run_pipeline()
        st.success('Pipeline completed.');st.rerun()
